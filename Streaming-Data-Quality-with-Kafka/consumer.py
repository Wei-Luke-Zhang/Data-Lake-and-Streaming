"""Validate dirty flight messages and route them without stopping the stream."""

import argparse
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple, Union


@dataclass(frozen=True)
class ValidationResult:
    cleaned: Optional[Dict[str, Any]]
    errors: Tuple[str, ...]
    raw_payload: str

    @property
    def is_valid(self) -> bool:
        return self.cleaned is not None and not self.errors


def _decode_payload(raw: Union[bytes, str]) -> Tuple[str, Optional[str]]:
    if isinstance(raw, str):
        return raw, None
    try:
        return raw.decode("utf-8"), None
    except UnicodeDecodeError:
        return raw.decode("utf-8", errors="replace"), "invalid_utf8"


def _country(value: Any, field: str, errors: List[str]) -> Optional[str]:
    if value is None:
        errors.append("missing_{}".format(field))
        return None
    if not isinstance(value, str):
        errors.append("invalid_{}_type".format(field))
        return None
    cleaned = " ".join(value.split())
    if not cleaned:
        errors.append("empty_{}".format(field))
        return None
    return cleaned.title()


def validate_payload(raw: Union[bytes, str]) -> ValidationResult:
    """Parse one JSON message, validate its schema, and normalize valid values."""
    raw_text, decode_error = _decode_payload(raw)
    if decode_error:
        return ValidationResult(None, (decode_error,), raw_text)

    try:
        payload = json.loads(raw_text)
    except (json.JSONDecodeError, TypeError):
        return ValidationResult(None, ("malformed_json",), raw_text)

    if not isinstance(payload, dict):
        return ValidationResult(None, ("payload_not_object",), raw_text)

    errors: List[str] = []
    origin = _country(payload.get("ORIGIN_COUNTRY_NAME"), "origin_country", errors)
    destination = _country(
        payload.get("DEST_COUNTRY_NAME"), "destination_country", errors
    )
    count = payload.get("count")
    if count is None:
        errors.append("missing_count")
    elif isinstance(count, bool) or not isinstance(count, int):
        errors.append("invalid_count_type")
    elif count < 0:
        errors.append("negative_count")

    if errors:
        return ValidationResult(None, tuple(errors), raw_text)

    cleaned = {
        "ORIGIN_COUNTRY_NAME": origin,
        "DEST_COUNTRY_NAME": destination,
        "count": count,
    }
    return ValidationResult(cleaned, (), raw_text)


def routed_value(
    raw: Union[bytes, str],
    topic: str,
    partition: int,
    offset: int,
    valid_topic: str,
    invalid_topic: str,
) -> Tuple[str, Dict[str, Any]]:
    result = validate_payload(raw)
    metadata = {"source_topic": topic, "partition": partition, "offset": offset}
    if result.is_valid:
        output = dict(result.cleaned or {})
        output["quality"] = "valid"
        output["source"] = metadata
        return valid_topic, output

    return invalid_topic, {
        "quality": "invalid",
        "errors": list(result.errors),
        "raw_payload": result.raw_payload,
        "source": metadata,
        "validated_at": datetime.now(timezone.utc).isoformat(),
    }


def run(args: argparse.Namespace) -> Dict[str, int]:
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition
    from kafka.structs import OffsetAndMetadata

    consumer = KafkaConsumer(
        args.input_topic,
        bootstrap_servers=args.bootstrap_server,
        group_id=args.group,
        auto_offset_reset=args.offset_reset,
        enable_auto_commit=False,
        consumer_timeout_ms=max(1, int(args.idle_seconds * 1000)),
        value_deserializer=None,
    )
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_server,
        acks="all",
        retries=5,
    )

    counts = {"processed": 0, "valid": 0, "invalid": 0}
    try:
        for message in consumer:
            output_topic, output = routed_value(
                message.value,
                message.topic,
                message.partition,
                message.offset,
                args.valid_topic,
                args.invalid_topic,
            )
            encoded_output = json.dumps(
                output, ensure_ascii=False, sort_keys=True
            ).encode("utf-8")
            producer.send(output_topic, key=message.key, value=encoded_output).get(
                timeout=30
            )
            partition = TopicPartition(message.topic, message.partition)
            consumer.commit({partition: OffsetAndMetadata(message.offset + 1, "")})
            counts["processed"] += 1
            counts["valid" if output_topic == args.valid_topic else "invalid"] += 1
            print(
                json.dumps(
                    {
                        "routed_to": output_topic,
                        "source_offset": message.offset,
                        "errors": output.get("errors", []),
                    },
                    sort_keys=True,
                ),
                flush=True,
            )
            if args.max_messages and counts["processed"] >= args.max_messages:
                break
    finally:
        producer.flush(timeout=30)
        producer.close()
        consumer.close()

    print(json.dumps(counts, sort_keys=True), flush=True)
    return counts


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", default="localhost:19095")
    parser.add_argument("--input-topic", default="flights.raw")
    parser.add_argument("--valid-topic", default="flights.valid")
    parser.add_argument("--invalid-topic", default="flights.invalid")
    parser.add_argument("--group", default="flight-quality-validator")
    parser.add_argument("--offset-reset", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--idle-seconds", type=float, default=10.0)
    parser.add_argument("--max-messages", type=int, default=0)
    return parser


if __name__ == "__main__":
    run(build_parser().parse_args())
