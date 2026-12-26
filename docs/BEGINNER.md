# Log Replay Benchmark for beginners

Imagine a mailroom receiving seven numbered envelopes. Two cannot enter the normal sorting process. A clerk writes down which five were accepted and in what order. A practice delivery then duplicates one envelope number, swaps two, or leaves one behind. The clerk can reconcile the outgoing list with the incoming list. A stopwatch measures only the clerk handing envelopes to the recorder and the recorder marking the tally.

Here, a line in a small file is an envelope. An ID names the accepted record. The counting sink is the recorder. The manifest is the checklist and stays the same for the same exercise. The stopwatch reading can change from run to run.

## Find the accepted records

In the [fixture](../fixtures/events.jsonl), line 3 contains an incomplete JSON object. Line 4 has a complete record with ID RP-03, so that ID can still be accepted. Line 6 repeats RP-02, which was already accepted at line 2. This leaves five accepted IDs in order (RP-01, RP-02, RP-03, RP-04, RP-05) and two invalid lines.

## Run or read the demo

Open the [saved duplicate manifest](../demo-output/duplicate.json) or reproduce it with the commands below from this repository's root in PowerShell. Choose a fresh output path when repeating the example.

```powershell
python -B .\replay.py --input fixtures/events.jsonl --scenario duplicate --batch-size 2 --output beginner-duplicate.json
$manifest = Get-Content -Raw .\beginner-duplicate.json | ConvertFrom-Json
$manifest.counts
$manifest.observed_ids -join ', '
```

1. Find `accepted_source_events` and `invalid_lines`. Together they account for the seven source lines.
2. Find RP-02 twice in `observed_ids`. These two deliveries come from the single accepted record at line 2. The invalid repeat at line 6 remains listed separately. The scenario delivers six items in three batches of two.
3. Compare with the [reorder manifest](../demo-output/reorder.json). The first delivery becomes RP-02, then RP-01 follows. Five IDs still arrive. Now open the [loss manifest](../demo-output/loss.json). RP-03 appears in `omitted_source_ids` and only four IDs arrive.
4. The replay command prints a JSON measurement to the terminal. `elapsed_ns` is the stopwatch interval. It excludes reading the file and planning the delivery order. `deliveries_per_second` divides the number of deliveries by that short interval. The result describes this tiny in-memory operation.

## Glossary

| Term | Plain-language meaning |
|---|---|
| JSONL | A text file with one JSON record per line |
| Source line | One line as it appeared in the input, whether accepted or invalid |
| Scenario | A chosen fixed change to the accepted order or number of deliveries |
| Batch | A consecutive group of IDs handed to the sink together |
| Counting sink | A local in-memory receiver that records arrival order and counts each ID |
| Manifest | A reproducible checklist of input accounting, planned delivery, and what was observed |
| Reconciliation | Checking that the records and counts balance from input to output |
| Monotonic clock | A clock for measuring intervals that does not go backward when the wall clock is adjusted |
| Throughput | Deliveries divided by elapsed seconds within the stated measurement boundary |

The useful demo question is whether you can explain what happened to every line and every delivered ID. The [engineering guide](ENGINEERING.md) gives the exact rules and timing scope.
