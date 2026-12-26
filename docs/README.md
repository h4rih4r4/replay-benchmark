# Log Replay Benchmark documentation

- [Engineering design](ENGINEERING.md) describes the input contract, sink, reconciliation, timing boundary, and recorded validation.
- [Beginner guide](BEGINNER.md) follows each synthetic event through source validation and delivery scenarios.
- [Interview preparation](INTERVIEW.md) covers technical questions, follow-ups, limitations, and AI assistance.
- [Project README](../README.md) gives the quickstart. Start with the [fixture](../fixtures/events.jsonl), [test suite](../test_replay.py), and [duplicate manifest](../demo-output/duplicate.json) when tracing a run.

## Source map and provenance

These links identify the roles supplied in the project brief. All replayed records came from the local synthetic fixture, and the build and validation neither fetched nor ran the linked repositories.

| Reference | Role for this project | Local use |
|---|---|---|
| [SigmaHQ Sigma](https://github.com/SigmaHQ/sigma) | Informed the generic detection context of the portfolio. | Replay exercises delivery and accounting with two synthetic record kinds. It contains no rule evaluation or Sigma implementation. |
| [SwiftOnSecurity Sysmon configuration](https://github.com/SwiftOnSecurity/sysmon-config) | Illustrates how telemetry collection choices can affect visibility. | The loss scenario omits a predeclared synthetic ID after input validation. It represents delivery loss only. Sysmon was not installed or used. |
| [Atomic Red Team](https://github.com/redcanaryco/atomic-red-team) | Background for considering small, isolated detection tests. | Replay delivers literal fixture IDs. Atomic tests, execution, and integration were outside the build and validation. |
| [Splunk BOTS v3](https://github.com/splunk/botsv3) | A possible future sample for a separately scoped exercise. | The repository contributed no events, adapters, or measurements to this MVP. |
| Gemini design feedback, as described in the brief | Design-level critique of robustness and replay. | The critique carries no code-audit or measured-performance claim. The local test and measurement evidence is recorded in the engineering guide. |
