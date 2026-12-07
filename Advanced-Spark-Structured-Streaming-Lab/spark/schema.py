"""Schema and validation rules shared by the advanced streaming lab."""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Dict, Optional, Tuple


DEVICE_PATTERN = r"^sensor-[0-9]+$"
EVENT_TIME_FORMAT = "%Y-%m-%dT%H:%M:%S.%f"
MIN_TEMPERATURE = -50.0
MAX_TEMPERATURE = 80.0
COUNTRY_ALIASES = {
    "FR": "France",
    "France": "France",
    "france": "France",
    "USA": "United States",
    "United States": "United States",
}


def event_schema():
    """Return the explicit Spark schema used to parse incoming JSON."""
    from pyspark.sql.types import StringType, StructField, StructType

    return StructType(
        [
            StructField("device_id", StringType(), nullable=True),
            StructField("event_time", StringType(), nullable=True),
            StructField("temperature", StringType(), nullable=True),
            StructField("country", StringType(), nullable=True),
            StructField("_corrupt_record", StringType(), nullable=True),
        ]
    )


def classify_payload(payload: str) -> Tuple[Optional[Dict[str, object]], Optional[str]]:
    """Apply the lab's validation rules without requiring Spark."""
    try:
        data = json.loads(payload)
    except (TypeError, json.JSONDecodeError):
        return None, "malformed_json"

    if not isinstance(data, dict):
        return None, "malformed_json"

    device_id = data.get("device_id")
    if device_id is None or device_id == "":
        return None, "missing_device_id"
    if not isinstance(device_id, str) or re.fullmatch(DEVICE_PATTERN, device_id) is None:
        return None, "invalid_device_id"

    event_time = data.get("event_time")
    if event_time is None or event_time == "":
        return None, "missing_event_time"
    if not isinstance(event_time, str):
        return None, "invalid_event_time"
    try:
        parsed_time = datetime.strptime(event_time, EVENT_TIME_FORMAT)
    except ValueError:
        return None, "invalid_event_time"

    if "temperature" not in data or data["temperature"] is None:
        return None, "missing_temperature"
    temperature = data["temperature"]
    if isinstance(temperature, bool) or not isinstance(temperature, (int, float)):
        return None, "invalid_temperature_type"
    if not MIN_TEMPERATURE <= float(temperature) <= MAX_TEMPERATURE:
        return None, "temperature_out_of_range"

    country = data.get("country")
    if country is None or country == "":
        return None, "missing_country"
    if not isinstance(country, str) or country not in COUNTRY_ALIASES:
        return None, "invalid_country"

    return (
        {
            "device_id": device_id,
            "event_time": parsed_time.isoformat(timespec="microseconds"),
            "temperature": float(temperature),
            "country": COUNTRY_ALIASES[country],
        },
        None,
    )
