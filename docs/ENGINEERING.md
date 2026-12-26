# Log Replay Benchmark engineering design

## Problem and scope

Input volume and sink volume can look similar even when a pipeline rejects records, delivers an ID twice, changes order, or skips a record. This MVP makes those events visible with a bounded local fixture, three fixed scenario changes, and a baseline. It demonstrates reconciliation, then measures how long one in-memory dispatch loop takes on the resulting schedule.

The project accepts only local input paths and writes one local manifest. The entire replay finishes in one invocation. There is no destination configuration, network transport, continuous producer, or external sink. The benchmark operates entirely on fixed synthetic records.

## Architecture and data flow

```text
fixtures/events.jsonl
  -> local_io validates the path and bounds the file read
  -> parse_stream classifies lines and keeps accepted IDs in source order
  -> schedule applies one named transformation to a copy of the accepted IDs
  -> split the schedule into consecutive bounded batches
  -> start monotonic clock -> dispatch into CountingSink -> stop clock
  -> reconcile order and counts
  -> exclusively create deterministic JSON manifest
  -> print a separate measurement JSON line to stdout
```

[local_io.py](../local_io.py) handles the file boundary and JSON parser. [replay.py](../replay.py) implements parsing, scheduling, batching, the sink, and the timing boundary. The sink holds a list of delivered IDs and a `Counter` keyed by ID. It appends each batch to the list and updates the counter. It deliberately records both occurrences of an intentionally duplicated ID, which makes duplicate delivery observable.

## Input and scenario contracts

Each record is a UTF-8 JSON object with exactly `event_id` and `kind`. IDs are case-sensitive and contain 1–48 ASCII letters, digits, underscores, or hyphens. Supported kinds are `heartbeat` and `inventory`. The file uses LF or CRLF and permits a final record without a newline. UTF-8 and JSON errors, repeated JSON object members, unsupported kinds, schema violations, blank lines, and oversized lines are classified as invalid with a 1-based line number. A subsequent record with the same ID as an accepted record is classified `duplicate_source_id` if it otherwise passes validation. Only the accepted IDs reach scheduling.

The file ceiling is 64 KiB and 1,000 lines. Exceeding either limit fails the run before a manifest is written. A line above 1,024 bytes, excluding its terminator, is individually invalid within those global ceilings.

| Scenario | Behavior on accepted IDs | Under the minimum |
|---|---|---|
| `baseline` | Copy the accepted sequence as-is | An empty sequence is valid. |
| `duplicate` | Insert a copy of the second accepted ID just after its original position. At least two IDs are required. | Leave the sequence intact and record `insufficient_valid_events`. |
| `reorder` | Swap the first two accepted IDs. At least two IDs are required. | Leave the sequence intact and record `insufficient_valid_events`. |
| `loss` | Omit the third accepted ID. At least three IDs are required. | Leave the sequence intact and record `insufficient_valid_events`. |

Each invocation selects one scenario. Batches preserve the scheduled order, with a maximum configured size from 1 to 32 and a possibly shorter final batch. No random seed or wall-clock schedule is involved.

## Accounting and output contracts

The manifest file includes accepted lines with their source IDs, invalid lines with reasons, scheduled order, observed order, per-ID counts, omitted IDs, scenario change and condition, and batch lengths. It contains no measurement values. The runtime compares sink order and sink counts against the schedule, then checks that processed deliveries equal accepted records plus extra duplicate deliveries minus omitted accepted records.

| Equation | What it tracks |
|---|---|
| `source_lines = accepted_source + invalid_source` | Every input line |
| `scheduled_deliveries = accepted_source + duplicate_deliveries - omitted_source` | Difference between accepted source and scheduled volume |
| `processed_deliveries = scheduled_deliveries = sum(observed_counts_by_id)` | Deliveries into the counting sink |
| `distinct_processed_ids = len(observed_counts_by_id)` | Unique delivered IDs |

In the [fixture](../fixtures/events.jsonl), line 2 is the accepted RP-02 and line 6 is a subsequent valid-shaped RP-02 record. The latter is rejected during source validation. The [duplicate manifest](../demo-output/duplicate.json) shows RP-02 intentionally scheduled twice from the accepted record at line 2. The source still has five accepted and two invalid lines. The manifest therefore records six processed deliveries, one extra delivery, and five distinct delivered IDs. In the [reorder manifest](../demo-output/reorder.json), volume and per-ID counts equal baseline, while RP-02 and RP-01 swap positions. The [loss manifest](../demo-output/loss.json) omits RP-03 from valid line 4, so it reports four processed deliveries, one omission, and the same two invalid input lines.

## Measurement boundary

`perf_counter_ns` is the monotonic interval clock. The measured interval starts immediately before the batch loop and ends immediately after the last sink call. It includes Python iteration and calls, recording IDs in a list, and updating the per-ID counter. It excludes reading and decoding JSONL, scenario construction, batch preparation, sink initialization, reconciliation, JSON serialization, and stdout.

Stdout reports the elapsed nanoseconds, processed deliveries, invalid source count, and `deliveries_per_second`. The formula divides processed deliveries by elapsed seconds. A clock interval of zero produces JSON `null`. Invalid lines provide context and never contribute to the throughput numerator. Timing varies with scheduling and clock readings, while identical fixture bytes, scenario, and batch size produce an identical manifest. The test suite checks this separation by varying the sampled clock values and comparing manifests.

## Implementation decisions and retrospective tradeoffs

The choices in the first column are implemented. Alternatives in the last column are retrospective discussion points and were not run or benchmarked.

| Implemented choice | Consequence in this lab | Retrospective alternative |
|---|---|---|
| Accept unique source IDs before scheduling. | A duplicate source record and an intentional duplicate delivery have separate counts and explanations. | Accepting repeated source IDs would require separate record identity, such as line number, to disambiguate deliveries from shared event IDs. |
| Use fixed scenario positions. | Each change can be audited from fixture order alone, including a no-op for insufficient input. | A seeded workload could exercise more populations. It would require defined workload distributions and stable generator semantics. |
| Materialize the small schedule and batch slices before timing. | Deliveries are inspectable and preparation stays outside the dispatch measurement. | Streaming would reduce memory growth for larger inputs and introduce different boundaries for parsing, buffering, and backpressure. |
| Keep order and per-ID counts in memory. | Reconciliation can detect a reorder even when totals match and can show which ID was duplicated or omitted. | A count-only sink would reduce bookkeeping but lose individual delivery and ordering evidence. A durable sink would measure a different system. |
| Separate a deterministic manifest file from stdout timing. | The manifest can support byte-level regression checks independent of scheduling noise. | A combined file could simplify archiving. Stable comparisons would then need a defined way to exclude measurement fields. |
| Use exclusive local file creation and finite inputs. | A run has predictable data limits and preserves existing outputs when a path collides. | Atomic output publication and configurable limits would need additional filesystem behavior and validation. A disk error during a write can leave a partial new file in the current implementation. |

## Validation and observed results

The recorded validation used PowerShell and Python 3.12.3. Run the equivalent commands below from this repository's root. Choose fresh output filenames on subsequent runs.

```powershell
python -B -m unittest discover -s . -v
python -B .\replay.py --scenario baseline --batch-size 2 --output validation-baseline.json
python -B .\replay.py --scenario duplicate --batch-size 2 --output validation-duplicate.json
python -B .\replay.py --scenario reorder --batch-size 2 --output validation-reorder.json
python -B .\replay.py --scenario loss --batch-size 2 --output validation-loss.json
```

All eight unittest tests passed. Each manifest reconciled seven source lines as five accepted and two invalid. The elapsed values were printed to stdout by single invocations launched concurrently. Rates below are those recorded values rounded to the nearest whole delivery per second.

| Scenario | Batches | Processed | Extra deliveries | Omitted | Elapsed ns | Deliveries/s |
|---|---|---:|---:|---:|---:|---:|
| [Baseline](../demo-output/baseline.json) | 2, 2, 1 | 5 | 0 | 0 | 61,900 | 80,775 |
| [Duplicate](../demo-output/duplicate.json) | 2, 2, 2 | 6 | 1 | 0 | 62,400 | 96,154 |
| [Reorder](../demo-output/reorder.json) | 2, 2, 1 | 5 | 0 | 0 | 58,800 | 85,034 |
| [Loss](../demo-output/loss.json) | 2, 2 | 4 | 0 | 1 | 119,200 | 33,557 |

The [tests](../test_replay.py) cover source-line reasons, exact order, repeated identity, omitted IDs, short batches, empty streams, bounds, stable manifests, defined zero-interval behavior, and file failures. A direct run of the command below exited with code 1 for traversal and created no escaped file.

```powershell
python -B .\replay.py --input fixtures/events.jsonl --output ../blocked-replay.json
```

## Limits on interpretation

The timing samples describe four to six sink deliveries per scenario, once each on the local runtime. They cannot establish production throughput, latency, capacity, or performance comparisons between scenarios. A production throughput study would need a defined workload, measurement boundary including the relevant transport and storage, repeated samples, and reproducible execution conditions. Those are retrospective considerations and were outside this exercise.

Both file paths stay under the project, with ordinary relative names, guarded parents, and exclusive output creation. The CLI holds the input, schedule, and observations in memory within its bounds. It measures no queue behavior, durable acknowledgments, retries, interactions between concurrent producers, or downstream detection behavior.
