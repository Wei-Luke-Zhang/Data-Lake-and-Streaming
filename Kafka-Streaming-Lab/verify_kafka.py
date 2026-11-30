"""Real-broker integration checks. Retain isolated test topics and evidence."""

import json
import subprocess
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

from kafka.admin import KafkaAdminClient, NewPartitions, NewTopic

from lab_common import ROOT, csv_text, producer, records, to_event


def main():
    run_id = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    prefix = "coursework-check-" + run_id
    evidence = ROOT / "results" / run_id
    evidence.mkdir(parents=True)
    admin = KafkaAdminClient(bootstrap_servers="localhost:9092")
    checks = []

    def topic(name, partitions=1):
        full = prefix + "-" + name
        admin.create_topics([NewTopic(full, partitions, 1)])
        return full

    def run(label, script, *args):
        with (evidence / (label + ".jsonl")).open("w") as output:
            subprocess.run([sys.executable, "-B", str(ROOT / script), *map(str, args)],
                           cwd=ROOT, stdout=output, stderr=subprocess.STDOUT,
                           check=True, timeout=90)
        return read(label)

    def read(label):
        return [json.loads(line) for line in (evidence / (label + ".jsonl")).read_text().splitlines()
                if line.startswith("{")]

    def consumed(label, name, count, script="csv_lab/consumer_csv.py", group=None):
        entries = run(label, script, "--topic", name, "--group", group or prefix + "-" + label,
                      "--max-messages", count, "--idle-seconds", 5)
        messages = [entry for entry in entries if entry["action"] == "consumed"]
        assert len(messages) == count, (label, len(messages), count)
        return messages

    def passed(name, **details):
        checks.append(dict(check=name, status="passed", **details))
        print(json.dumps(checks[-1]), flush=True)

    try:
        csv_topic = topic("csv")
        run("csv-producer", "csv_lab/producer_csv.py", "--topic", csv_topic, "--delay", 0)
        first = consumed("csv-first", csv_topic, 200, group=prefix + "-resume")
        expected = [csv_text(row) for row in records(ROOT / "csv_lab/data/transactions.csv")]
        assert [entry["value"] for entry in first] == expected
        assert [entry["offset"] for entry in first] == list(range(200))
        consumed("csv-resume", csv_topic, 0, group=prefix + "-resume")
        replay = consumed("csv-replay", csv_topic, 200)
        assert [entry["value"] for entry in replay] == expected
        passed("csv_order_offsets_resume_replay", count=200, resumed_count=0, replayed_count=200)

        dirty_csv = topic("csv-dirty")
        run("csv-dirty-producer", "csv_lab/producer_csv.py", "--topic", dirty_csv,
            "--file", ROOT / "csv_lab/data/transactions_dirty.csv", "--delay", 0)
        dirty_rows = consumed("csv-dirty-consumer", dirty_csv, 14)
        assert [e["value"] for e in dirty_rows] == [csv_text(r) for r in records(ROOT / "csv_lab/data/transactions_dirty.csv")]
        passed("csv_dirty_preserved", count=14)

        for phase, filename, total, valid, rejected, filtered in (
                ("clean", "transactions.csv", 200, 200, 0, 166),
                ("dirty", "transactions_dirty.csv", 14, 6, 8, 3)):
            raw = topic(phase + "-raw", 3)
            selected = topic(phase + "-filtered", 3)
            errors = topic(phase + "-errors")
            entries = run(phase + "-producer", "json_lab/producer_json.py", "--topic", raw,
                          "--filtered-topic", selected, "--errors-topic", errors,
                          "--file", ROOT / "csv_lab/data" / filename, "--delay", 0)
            summary = entries[-1]
            assert (summary["raw"], summary["valid"], summary["rejected"], summary["filtered"]) == (total, valid, rejected, filtered)
            messages = consumed(phase + "-raw", raw, total, "json_lab/consumer_json.py")
            statuses = Counter(e["status"] for e in messages)
            assert (statuses["accepted"], statuses["rejected"]) == (valid, rejected)
            selected_rows = consumed(phase + "-filtered", selected, filtered, "json_lab/consumer_json.py")
            assert all(e["status"] == "accepted" for e in selected_rows)
            error_rows = consumed(phase + "-errors", errors, rejected, "json_lab/consumer_json.py")
            assert all(e["status"] == "rejected" for e in error_rows)
            passed("json_" + phase, raw=total, valid=valid, rejected=rejected, filtered=filtered)

        evolution = topic("evolution")
        event = to_event(["1", "100", "10.50", "2024-01-01 10:00:00"], 2)
        missing = dict(event)
        del missing["timestamp"]
        optional = dict(event, extra_note="allowed")
        del optional["currency"]
        client = producer()
        try:
            for value in (json.dumps(event).encode(), json.dumps(optional).encode(),
                          json.dumps(missing).encode(), b"not-json"):
                client.send(evolution, value=value).get(timeout=20)
        finally:
            client.close()
        messages = consumed("evolution", evolution, 4, "json_lab/consumer_json.py")
        assert [e["status"] for e in messages] == ["accepted", "accepted", "rejected", "rejected"]
        replay = consumed("evolution-replay", evolution, 4, "json_lab/consumer_json.py")
        assert [e["status"] for e in replay] == [e["status"] for e in messages]
        passed("schema_evolution_malformed_and_json_replay", accepted=2, rejected=2)

        parallel_topic = topic("groups")

        def group_round(label, partitions):
            group = prefix + "-parallel-group"
            processes, handles = [], []
            try:
                for index in range(2):
                    handle = (evidence / f"{label}-{index}.jsonl").open("w")
                    handles.append(handle)
                    processes.append(subprocess.Popen([
                        sys.executable, "-B", str(ROOT / "csv_lab/consumer_csv.py"),
                        "--topic", parallel_topic, "--group", group,
                        "--client-id", str(index), "--idle-seconds", "15"],
                        stdout=handle, stderr=subprocess.STDOUT, cwd=ROOT))
                deadline = time.monotonic() + 12
                while time.monotonic() < deadline:
                    info = admin.describe_consumer_groups([group])[0]
                    if info.state == "Stable" and len(info.members) == 2:
                        break
                    time.sleep(0.25)
                else:
                    raise AssertionError("Two consumers did not join in time")
                client = producer()
                try:
                    for index in range(12):
                        client.send(parallel_topic, str(index).encode(),
                                    partition=index % partitions).get(timeout=20)
                finally:
                    client.close()
                for process in processes:
                    assert process.wait(timeout=35) == 0
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.terminate()
                        process.wait(timeout=10)
                for handle in handles:
                    handle.close()
            grouped = [[e for e in read(f"{label}-{i}") if e["action"] == "consumed"] for i in range(2)]
            messages = [e for group_rows in grouped for e in group_rows]
            expected_count = 12
            assert len(messages) == expected_count
            positions = [(e["partition"], e["offset"]) for e in messages]
            assert len(set(positions)) == expected_count
            owners = defaultdict(set)
            for i, entries in enumerate(grouped):
                by_partition = defaultdict(list)
                for entry in entries:
                    owners[entry["partition"]].add(i)
                    by_partition[entry["partition"]].append(entry["offset"])
                assert all(offsets == sorted(offsets) for offsets in by_partition.values())
            assert all(len(members) == 1 for members in owners.values())
            counts = [len(entries) for entries in grouped]
            assert (sum(n > 0 for n in counts) == (1 if partitions == 1 else 2))
            passed(label, partitions=partitions, consumer_counts=counts,
                   per_partition_offsets_increasing=True)

        group_round("one-partition-two-consumers", 1)
        admin.create_partitions({parallel_topic: NewPartitions(3)})
        group_round("three-partitions-two-consumers", 3)
    finally:
        admin.close()
        (evidence / "summary.json").write_text(json.dumps(dict(run_id=run_id, topic_prefix=prefix, checks=checks), indent=2) + "\n")
    print(f"Evidence: {evidence}")


if __name__ == "__main__":
    main()
