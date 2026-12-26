# Log Replay Benchmark

Replay a small synthetic JSONL fixture into an in-memory counting sink. Inspect how fixed duplication, reordering, and omission affect the delivered stream and reconcile every input line. The benchmark runs once per invocation and uses only local files and memory.

The [documentation pack](docs/README.md) includes the engineering design, a beginner walkthrough, interview preparation, and a source map.

## Run the demo

Run these commands from this repository's root in PowerShell using Python 3.9 or newer.

```powershell
python -B .\replay.py --input fixtures/events.jsonl --scenario baseline --batch-size 2 --output walkthrough-baseline.json
python -B .\replay.py --scenario duplicate --batch-size 2 --output walkthrough-duplicate.json
python -B .\replay.py --scenario reorder --batch-size 2 --output walkthrough-reorder.json
python -B .\replay.py --scenario loss --batch-size 2 --output walkthrough-loss.json
Get-Content -Raw .\walkthrough-duplicate.json
python -B -m unittest discover -s . -v
```

The CLI resolves paths under `replay-benchmark/`, independent of the shell's current directory. The input defaults to `fixtures/events.jsonl`. Batch size defaults to 1 and accepts integers from 1 through 32. Choose fresh `.json` paths on subsequent runs. Output directories must already exist. The [validation manifests](demo-output/) use the bundled fixture with batch size 2.

## Fixture and scenario design

Each UTF-8 JSONL record has exactly two fields. `event_id` is a case-sensitive ID of 1–48 ASCII letters, digits, underscores, or hyphens. `kind` is `heartbeat` or `inventory`. Lines use LF or CRLF, and the last line may omit the newline. The first valid occurrence of an ID is accepted. Later valid records with that source ID are counted as invalid lines. JSON or UTF-8 errors, blank lines, oversized lines, unknown kinds, and schema violations are also counted with a reason and a 1-based line number.

Every scenario starts from accepted IDs in source order. Scenarios apply independently.

| Scenario | Fixed rule | Minimum accepted events |
|---|---|---|
| `baseline` | Deliver in source order | 0 |
| `duplicate` | Deliver the second ID twice consecutively | 2 |
| `reorder` | Swap the first and second IDs | 2 |
| `loss` | Omit the third ID | 3 |

When data falls short of the minimum, the manifest records `insufficient_valid_events` and preserves the accepted order. The resulting schedule is split into consecutive batches, with a short final batch when necessary. The sink observes the original IDs and updates both the delivered order and the per-ID counts.

## Read the manifest and measurement

The output file is the deterministic manifest. It lists accepted IDs with source line numbers, invalid lines with reasons, scheduled and observed orders, per-ID counts, omitted IDs, the scenario change, batch lengths, and count totals.

- `source_lines = accepted_source + invalid_source`
- `scheduled_deliveries = accepted_source + duplicate_deliveries - omitted_source`
- `processed_deliveries = scheduled_deliveries = sum(observed_counts_by_id)`
- `distinct_processed_ids` counts unique IDs observed by the sink. Intentional replay duplicates count as deliveries and retain their source IDs.

Standard output carries a separate measurement as one JSON line. `perf_counter_ns` brackets batch dispatch, recording order, and updating the in-memory counts. The interval includes Python loop and sink overhead and excludes file reads, parsing, scenario and batch preparation, reconciliation, and manifest writing. `deliveries_per_second` is processed deliveries divided by elapsed seconds. An elapsed duration of zero yields `null`. The invalid count is source context for the measurement and stays outside its throughput numerator.

## Analyst walkthrough

1. In the baseline manifest, locate seven source lines, five accepted IDs, and two invalid lines. Line 3 has malformed JSON. Line 6 repeats the accepted source ID RP-02.
2. In the duplicate manifest, trace RP-02 to two adjacent deliveries and a per-ID count of two. The processed count rises to six while accepted and invalid source counts stay fixed. The reorder manifest also preserves the source counts and delivers five IDs, with RP-02 first. The loss manifest records RP-03 as omitted and processes four deliveries.
3. Reconcile the counts with the formulas above. Explain how a pipeline could report apparently healthy volume while duplicating a record or changing order.
4. Read the stdout measurement alongside the manifest. State exactly what was timed and the number of processed deliveries. The fixture is too small to draw throughput or scenario performance conclusions.

## Validation and limits

The unittest suite covers order, duplicate identity, omission, batching, invalid lines, input ceilings, empty streams, deterministic manifests, count reconciliation, zero clock intervals, and file failures. The CLI rejects the entire input above 64 KiB or 1,000 lines. An individual line above 1,024 bytes, excluding its line terminator, is recorded as invalid within those file limits.

Paths use ordinary project-relative names and exclude traversal, device names, and linked parents or inputs. Reports use exclusive creation. Fatal file and limit errors return a diagnostic and a nonzero exit. An interrupted write can leave a partial file at the newly created path.

The sink keeps the small schedule and observations in memory. This measures one local dispatch loop with no queue, persistence, concurrency, production ingestion, or end-to-end latency measurement. Run-to-run timings are sensitive to clock resolution and scheduling.
