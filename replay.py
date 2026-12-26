"""Replay bounded synthetic IDs into an in-memory counting sink."""

import argparse
from collections import Counter
import json
import re
import sys
from time import perf_counter_ns

from local_io import load_json, read_input, write_new_json


MAX_LINES = 1000
MAX_LINE_BYTES = 1024
MAX_BATCH_SIZE = 32
EVENT_ID = re.compile(r"[A-Za-z0-9_-]{1,48}")
SCENARIOS = {
    "baseline": "Deliver each accepted event in source order.",
    "duplicate": "Repeat the second accepted event immediately after its first delivery.",
    "reorder": "Swap the first and second accepted events.",
    "loss": "Omit the third accepted event.",
}


def parse_stream(data):
    lines = data.split(b"\n")
    if lines[-1] == b"":
        lines.pop()
    if len(lines) > MAX_LINES:
        raise ValueError(f"input exceeds {MAX_LINES} lines")
    accepted, invalid, seen = [], [], set()
    for number, raw in enumerate(lines, 1):
        if raw.endswith(b"\r"):
            raw = raw[:-1]
        event_id, reason = parse_line(raw, seen)
        if reason is not None:
            invalid.append({"line": number, "reason": reason})
            continue
        accepted.append({"line": number, "event_id": event_id})
        seen.add(event_id)
    return accepted, invalid


def parse_line(raw, seen):
    if len(raw) > MAX_LINE_BYTES:
        return None, "line_too_long"
    if not raw.strip():
        return None, "blank_line"
    try:
        event = load_json(raw)
    except (ValueError, RecursionError):
        return None, "invalid_json_or_utf8"
    if not isinstance(event, dict) or set(event) != {"event_id", "kind"}:
        return None, "invalid_event_shape"
    event_id = event["event_id"]
    if not isinstance(event_id, str) or not EVENT_ID.fullmatch(event_id):
        return None, "invalid_event_id"
    if event["kind"] not in ("heartbeat", "inventory"):
        return None, "unsupported_kind"
    if event_id in seen:
        return None, "duplicate_source_id"
    return event_id, None


def schedule(source_ids, scenario):
    deliveries = source_ids.copy()
    change = {"status": "applied", "event_ids": []}
    if scenario == "baseline":
        change["status"] = "baseline"
    elif scenario == "loss" and len(deliveries) >= 3:
        change["event_ids"] = [deliveries.pop(2)]
    elif scenario == "duplicate" and len(deliveries) >= 2:
        change["event_ids"] = [deliveries[1]]
        deliveries.insert(2, deliveries[1])
    elif scenario == "reorder" and len(deliveries) >= 2:
        change["event_ids"] = deliveries[:2]
        deliveries[0], deliveries[1] = deliveries[1], deliveries[0]
    else:
        change["status"] = "insufficient_valid_events"
    return deliveries, change


class CountingSink:
    def __init__(self):
        self.order = []
        self.counts = Counter()

    def accept_batch(self, batch):
        self.order.extend(batch)
        self.counts.update(batch)


def replay(data, scenario, batch_size):
    if scenario not in SCENARIOS:
        raise ValueError("unknown replay scenario")
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise ValueError(f"batch size must be between 1 and {MAX_BATCH_SIZE}")
    accepted, invalid = parse_stream(data)
    source_ids = [event["event_id"] for event in accepted]
    deliveries, change = schedule(source_ids, scenario)
    batches = [deliveries[i:i + batch_size] for i in range(0, len(deliveries), batch_size)]
    sink = CountingSink()

    start = perf_counter_ns()
    for batch in batches:
        sink.accept_batch(batch)
    elapsed_ns = perf_counter_ns() - start

    processed = sum(sink.counts.values())
    duplicate_deliveries = processed - len(sink.counts)
    omitted_ids = [event_id for event_id in source_ids if event_id not in sink.counts]
    if (
        sink.order != deliveries or sink.counts != Counter(deliveries)
        or processed != len(accepted) + duplicate_deliveries - len(omitted_ids)
    ):
        raise RuntimeError("counting sink reconciliation failed")

    manifest = {
        "schema_version": 1,
        "scenario": scenario,
        "scenario_condition": SCENARIOS[scenario],
        "scenario_change": change,
        "accepted_source_events": accepted,
        "invalid_lines": invalid,
        "omitted_source_ids": omitted_ids,
        "scheduled_ids": deliveries,
        "observed_ids": sink.order,
        "observed_counts_by_id": dict(sink.counts),
        "batch_size": batch_size,
        "batch_lengths": [len(batch) for batch in batches],
        "counts": {
            "source_lines": len(accepted) + len(invalid),
            "accepted_source": len(accepted),
            "invalid_source": len(invalid),
            "duplicate_deliveries": duplicate_deliveries,
            "omitted_source": len(omitted_ids),
            "scheduled_deliveries": len(deliveries),
            "processed_deliveries": processed,
            "distinct_processed_ids": len(sink.counts),
        },
    }
    measurement = {
        "timed_scope": "batch dispatch and in-memory order recording and counting",
        "clock": "perf_counter_ns",
        "elapsed_ns": elapsed_ns,
        "processed_deliveries": processed,
        "invalid_source_lines": len(invalid),
        "deliveries_per_second": processed * 1_000_000_000 / elapsed_ns if elapsed_ns else None,
    }
    return manifest, measurement


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="fixtures/events.jsonl")
    parser.add_argument("--output", required=True, help="new project-relative manifest .json file")
    parser.add_argument("--scenario", choices=SCENARIOS, default="baseline")
    parser.add_argument("--batch-size", type=int, default=1)
    args = parser.parse_args(argv)
    try:
        manifest, measurement = replay(read_input(args.input), args.scenario, args.batch_size)
        write_new_json(args.output, manifest)
    except (OSError, ValueError, RuntimeError) as error:
        print(f"replay failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps(measurement, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
