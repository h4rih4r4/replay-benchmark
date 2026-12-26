from contextlib import redirect_stderr, redirect_stdout
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from local_io import MAX_INPUT_BYTES, ROOT, read_input
from replay import MAX_LINES, MAX_LINE_BYTES, main, parse_stream, replay


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.data = read_input("fixtures/events.jsonl")

    def test_orders_duplicates_and_losses_with_deterministic_batches(self):
        expected = {
            "baseline": ([1, 2, 3, 4, 5], [], [2, 2, 1]),
            "duplicate": ([1, 2, 2, 3, 4, 5], [2], [2, 2, 2]),
            "reorder": ([2, 1, 3, 4, 5], [1, 2], [2, 2, 1]),
            "loss": ([1, 2, 4, 5], [3], [2, 2]),
        }
        for scenario, (order, changed, batches) in expected.items():
            with self.subTest(scenario=scenario):
                manifest, _ = replay(self.data, scenario, 2)
                ids = [f"RP-{number:02}" for number in order]
                self.assertEqual(manifest["scheduled_ids"], ids)
                self.assertEqual(manifest["observed_ids"], ids)
                self.assertEqual(manifest["scenario_change"]["event_ids"],
                                 [f"RP-{number:02}" for number in changed])
                self.assertEqual(manifest["batch_lengths"], batches)
                self.assertEqual(manifest["observed_counts_by_id"]["RP-02"],
                                 2 if scenario == "duplicate" else 1)
                self.assertEqual(manifest["omitted_source_ids"],
                                 ["RP-03"] if scenario == "loss" else [])

    def test_invalid_lines_and_reconciliation(self):
        for scenario in ("baseline", "duplicate", "reorder", "loss"):
            with self.subTest(scenario=scenario):
                manifest, measurement = replay(self.data, scenario, 1)
                counts = manifest["counts"]
                self.assertEqual(manifest["invalid_lines"], [
                    {"line": 3, "reason": "invalid_json_or_utf8"},
                    {"line": 6, "reason": "duplicate_source_id"},
                ])
                self.assertEqual([event["line"] for event in manifest["accepted_source_events"]],
                                 [1, 2, 4, 5, 7])
                self.assertEqual(counts["source_lines"], 7)
                self.assertEqual(counts["source_lines"], counts["accepted_source"] + counts["invalid_source"])
                self.assertEqual(counts["processed_deliveries"],
                                 counts["accepted_source"] + counts["duplicate_deliveries"]
                                 - counts["omitted_source"])
                self.assertEqual(sum(manifest["observed_counts_by_id"].values()),
                                 counts["scheduled_deliveries"])
                self.assertEqual(measurement["processed_deliveries"], counts["processed_deliveries"])
                self.assertEqual(measurement["invalid_source_lines"], counts["invalid_source"])

    def test_parse_reasons_and_final_line_without_newline(self):
        data = b"\n".join([
            b"", b"\xff", b"[]", b'{"event_id":1,"kind":"heartbeat"}',
            b'{"event_id":"A","kind":"other"}', b"x" * (MAX_LINE_BYTES + 1),
            b'{"event_id":"A","kind":"heartbeat"}\r',
            b'{"event_id":"A","event_id":"B","kind":"heartbeat"}',
            b'{"event_id":"B","kind":"inventory"}',
        ])
        accepted, invalid = parse_stream(data)
        self.assertEqual(accepted, [{"line": 7, "event_id": "A"}, {"line": 9, "event_id": "B"}])
        self.assertEqual([row["reason"] for row in invalid], [
            "blank_line", "invalid_json_or_utf8", "invalid_event_shape", "invalid_event_id",
            "unsupported_kind", "line_too_long", "invalid_json_or_utf8",
        ])

    def test_limits_and_insufficient_valid_events(self):
        self.assertEqual(len(parse_stream(b"\n" * MAX_LINES)[1]), MAX_LINES)
        with self.assertRaisesRegex(ValueError, "exceeds 1000 lines"):
            parse_stream(b"\n" * (MAX_LINES + 1))
        for size in (0, 33):
            with self.assertRaisesRegex(ValueError, "batch size"):
                replay(self.data, "baseline", size)
        for scenario in ("duplicate", "reorder", "loss"):
            manifest, _ = replay(b"", scenario, 32)
            self.assertEqual(manifest["scenario_change"]["status"], "insufficient_valid_events")
            self.assertEqual(manifest["counts"]["processed_deliveries"], 0)
            self.assertEqual(manifest["batch_lengths"], [])

    def test_timing_does_not_affect_manifest_and_zero_interval_is_defined(self):
        with patch("replay.perf_counter_ns", side_effect=[100, 100, 200, 300]):
            first, zero = replay(self.data, "duplicate", 3)
            second, measured = replay(self.data, "duplicate", 3)
        self.assertEqual(first, second)
        self.assertEqual(zero["elapsed_ns"], 0)
        self.assertIsNone(zero["deliveries_per_second"])
        self.assertEqual(measured["elapsed_ns"], 100)
        self.assertEqual(measured["deliveries_per_second"], 60_000_000)


class ReplayCliTests(unittest.TestCase):
    def run_cli(self, *args):
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as stderr:
            result = main(list(args))
        return result, stderr.getvalue()

    def test_manifest_bytes_stable_and_output_cannot_be_replaced(self):
        with tempfile.TemporaryDirectory(prefix="test-", dir=ROOT) as directory:
            first, second = (Path(directory) / name for name in ("one.json", "two.json"))
            first_arg, second_arg = (path.relative_to(ROOT).as_posix() for path in (first, second))
            self.assertEqual(self.run_cli("--output", first_arg)[0], 0)
            self.assertEqual(self.run_cli("--output", second_arg)[0], 0)
            original = first.read_bytes()
            self.assertEqual(original, second.read_bytes())
            self.assertEqual(self.run_cli("--output", first_arg, "--scenario", "loss")[0], 1)
            self.assertEqual(first.read_bytes(), original)

    def test_bounded_file_and_line_failures_leave_no_manifest(self):
        with tempfile.TemporaryDirectory(prefix="test-", dir=ROOT) as directory:
            folder = Path(directory)
            source, report = folder / "input.jsonl", folder / "manifest.json"
            args = ("--input", source.relative_to(ROOT).as_posix(),
                    "--output", report.relative_to(ROOT).as_posix())
            for data, error in [(b" " * (MAX_INPUT_BYTES + 1), "bytes"),
                                (b"\n" * (MAX_LINES + 1), "lines")]:
                source.write_bytes(data)
                code, stderr = self.run_cli(*args)
                self.assertEqual(code, 1)
                self.assertIn(error, stderr)
                self.assertFalse(report.exists())

    def test_rejects_escaping_and_device_paths(self):
        for args in [("--output", "../manifest.json"), ("--output", "CON.json"),
                     ("--input", "C:\\events.jsonl", "--output", "unused.json")]:
            with self.subTest(args=args):
                code, error = self.run_cli(*args)
                self.assertEqual(code, 1)
                self.assertIn("project-relative", error)


if __name__ == "__main__":
    unittest.main()
