# Decision records

One file per decision, named `ADR-00N-short-slug.md`, using the house template.
An ADR is written when the decision is made, from the evidence available then; when later
evidence changes the decision, a new ADR supersedes the old one instead of editing it.

| ADR | Decision | Status | Rests on |
|---|---|---|---|
| [ADR-001](ADR-001-layered-curated-tables.md) | Raw exports stay untouched; curated data is built in three Iceberg layers (bronze, silver, gold) | Accepted | data_findings.md, profiling notebook |
| [ADR-002](ADR-002-promotion-metric-definitions.md) | Business definitions behind the promotion numbers: a sale counts when placed (outcomes shown beside it), the app clock fix, one event vocabulary across platforms, comparable ordinary days and lift, the reseller out of lift but in totals | Accepted (◆ items to be confirmed with Nana and Finance) | F-01, F-03, F-04, F-05, cut-over and reseller rows in data_findings.md |
| [ADR-003](ADR-003-duplicates-corrections-traceability.md) | How duplicates and corrections are applied, and how every change stays traceable: latest export wins, identical event copies only, corrections set the value with recorded value and reason kept, rejected corrections quarantined, snapshot notes on every write, one row per pipeline run in a run table, checks before a run counts | Accepted | F-02, F-06, F-08; audit-log discussion (2026-12-24) |
| ADR-004 | Layout of the curated tables: partitioning, file size, compression | Planned: needs the file-layout experiments | runtime_report.md, Part 4 |
| ADR-005 | How uneven work across tasks is handled (legacy file skew, hot products, promo-window matching without a nested-loop join) | Planned: needs the Spark build | profiling notebook, Spark UI of the build |
| ADR-006 | Whether distributed processing is justified at today's volume and at 3×, tested against a single-machine alternative that was actually run | Planned: needs the Spark timings and a lean single-machine run | runtime_report.md |

ADR-004 to ADR-006 are decisions about performance; they are written once the measurements
exist, so they rest on numbers rather than expectations.
