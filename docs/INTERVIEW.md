# Log Replay Benchmark interview preparation

## Opening explanation

“This local MVP replays a small JSONL fixture into a counting sink in memory. It exercises a baseline and fixed cases for duplication, reorder, and loss. Each run saves a reproducible manifest that reconciles source lines and delivered IDs. It prints a separate measurement of the in-memory dispatch loop.”

Show the [fixture](../fixtures/events.jsonl), [replay implementation](../replay.py), [tests](../test_replay.py), and [duplicate manifest](../demo-output/duplicate.json). The [engineering guide](ENGINEERING.md#validation-and-observed-results) has the exact run commands, captured measurements, and sample sizes.

## Questions and follow-ups

### What is the purpose of the sink?

The sink appends each delivered ID to a list and updates a counter by ID. It provides both exact observed order and observed multiplicity. The caller checks those against the schedule and verifies the relationship between accepted, duplicate, omitted, and processed counts. The sink is process-local and loses its state when the invocation ends. The manifest persists the resulting evidence.

**Follow-up — Would a total count alone have shown the reorder?** The reorder scenario still delivers five items with the same per-ID counts. Only the observed ID sequence shows that RP-02 arrived ahead of RP-01. Tracking order makes that visible and adds work to the timed loop.

### How do you distinguish a duplicate input line from a duplicate delivery?

Source validation first accepts RP-02 from line 2. Line 6 contains the same ID and is recorded as `duplicate_source_id`. The duplicate scenario inserts an extra delivery of the accepted RP-02 next to its original scheduled position. It preserves the ID and changes only delivery accounting.

**Follow-up — What would you change if the producer reused IDs legitimately?** Define a record identity separate from the event ID, such as a source and sequence pair. Keep source identity and event identity in the manifest so a repeated event ID can be attributed correctly. The current contract requires uniqueness among accepted source records.

### Walk through the count reconciliation.

The fixture has seven source lines. Five are accepted, while two are invalid. Baseline and reorder each deliver five. Duplicate adds one extra delivery and processes six, with five distinct IDs. Loss omits RP-03 and processes four, all distinct. Ordered membership explains differences that a total cannot describe.

**Follow-up — Why does loss keep the accepted count at five?** RP-03 was accepted from line 4 and later removed from the delivery schedule. The two invalid lines never reach scheduling. Those facts support two different explanations for why a record did not appear at the sink.

### What makes the manifest deterministic?

The same fixture and options produce the same source classification, positional scenario change, batches, schedule, observations, and sorted-key JSON. There are no timestamps or timing fields in the manifest. The batch size affects the manifest's batch lengths, while preserving the selected delivery order and count.

**Follow-up — Why put timings on stdout?** Elapsed time is volatile. Storing it separately leaves the evidence manifest directly comparable across runs. One unittest uses different mocked clock readings and checks that the manifests stay equal. Another verifies byte-equivalent files from two CLI calls.

### What exactly does the timing measure?

The monotonic interval around batch dispatch includes the Python loop, sink calls, list extension, and counter updates. File reads, parsing, batching, and reconciliation sit outside the interval. Throughput is the number of processed deliveries divided by the elapsed seconds. Invalid input lines are reported for context.

**Follow-up — Does the duplicate scenario's recorded rate make it faster?** The one-shot samples were four to six deliveries and were launched concurrently. The measured rates describe those invocations. They cannot support an ordering of scenario performance or a production-throughput claim.

### What happens if there is no usable input or the limits are exceeded?

An empty stream is valid and produces zero deliveries, and a scenario with too few accepted IDs records an explicit no-op. An overlong individual line inside the global cap is counted as invalid. A file over 64 KiB or above 1,000 lines fails before manifest creation. The CLI also rejects escaping paths and refuses to replace existing reports.

**Follow-up — Why support a zero-clock interval even for a valid schedule?** A clock may give equal readings for a short operation. The measurement reports `null` throughput when elapsed nanoseconds is zero to keep division defined. A dedicated test covers that case.

### What would a realistic next validation stage need?

It would start by defining which pipeline activities to measure, what mix and volume of input records to use, and how to treat retries, backpressure, and persistence. A production study would need repeated runs under reported conditions and external evidence about that environment. A safer local extension could add a bounded reference workload and repeated sample summaries under a separate validation scope.

**Follow-up — Did the current demo validate real loss or backpressure?** Its loss is the deliberate omission of a fixed accepted ID. It validates the manifest's explanation of that omission. The in-memory sink has no queue, network, or durable delivery protocol to exercise.

## Discuss sources and AI assistance directly

The [source map](README.md#source-map-and-provenance) identifies Sigma and Sysmon configuration as background context, Atomic Red Team as background on small tests, and BOTS v3 as a possible future sample. The recorded runs used only the local synthetic fixture. Codex assisted with the implementation, fixture, tests, documentation, and the local validation runs. The brief reports Gemini feedback at the design level on robustness and replay. That feedback does not substantiate a code audit or a performance claim. Discuss the code paths and evidence you have reviewed and reproduced, and reserve claims about authorship or deployment for separately documented work.
