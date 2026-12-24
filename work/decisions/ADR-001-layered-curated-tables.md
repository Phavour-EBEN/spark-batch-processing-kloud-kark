# ADR-001: Keep the raw exports untouched and build curated data in three Iceberg layers

- **Status:** Accepted
- **Date:** 2026-12-24
- **Decision owner:** Data engineer (Phavour-EBEN)

## Context

Nana needs one promotion-performance table she can trust, and Adwoa needs tables she can
query with SQL. Between the raw exports and those tables sit ten known problems
(data_findings.md, F-01 to F-10), and more requirements are announced but not yet known:
a last-90-days view by day and category, and a reason column on corrections. Both must land
without rebuilding history.

What the raw exports look like today (full history, cohort_1):

- 9,255 Parquet files, most of them tiny (8,843 files of ~35 KB on the new platform), plus
  CSV order exports. Reading them is slow because of the file count, not the bytes (2.16 GB).
- Two platforms with different schemas, event names, money units and time types (F-04),
  and a silent type change in order `customer_id` (F-07).
- The same rows delivered more than once: November orders exported twice (F-02),
  9–12 February 2026 events resent (F-08).
- Corrections arrive separately from Finance (F-06) and change past revenue.

The brief also sets a rule: the raw exports are evidence and are never modified, moved or
deleted. Everything we produce goes into the Iceberg catalog `lake` or our own folders.

So the question is how many steps lie between the raw files and Nana's table, and what each
step is responsible for.

## Decision

We leave the raw exports untouched and build three layers of Iceberg tables in `lake`:
**bronze** holds every source row as delivered, typed with an explicit schema and tagged with
where it came from; **silver** holds one row per real event and per real order line, after
cleaning, deduplication and corrections; **gold** holds the business tables Nana and Adwoa
query, starting with promotion performance.

| Layer | One row is | Responsibility | Row-count check |
|---|---|---|---|
| raw (not ours) | whatever the export wrote | evidence, never touched | — |
| bronze | one source row, as delivered | read each source and era with an explicit schema; check file schemas up front and stop on a mismatch; record the source file, export date, platform and load run; nothing removed | bronze = raw, row for row (events 107,923,388; order lines 5,310,290) |
| silver | one real event / one real order line | one event vocabulary and money unit; app clock fixed; duplicates removed (latest export wins); Finance corrections applied; business definitions applied (ADR-002, ADR-003) | silver = bronze − documented removals (expected 5,089,479 order lines) |
| gold | one business fact (e.g. one promotion window) | promotion performance and lift vs ordinary days; later the 90-day day/category view | totals agree with silver |

Each layer reads only from the layer before it. Every removal between bronze and silver has
a named reason, so the reconciliation in data_findings.md can account for every row.

## Alternatives considered

### Alternative A: one job straight from raw files to the promotion table

- **How it would work:** a single job reads the raw exports, cleans them in memory and writes
  the final table, as the analyst's script does today.
- **Why it is attractive:** the least code and the fewest tables; nothing stored twice.
- **Why rejected:** every rerun pays again for reading 9,255 small files and for every
  cleaning step; there is no point at which rows can be counted and reconciled, so a wrong
  number cannot be traced back to its cause; and each new question (the 90-day view) means
  another job that repeats all the cleaning, with the risk that two jobs clean differently
  and give Nana two different revenue figures.

### Alternative B: two layers, raw files straight into silver

- **How it would work:** the cleaning job reads the raw files directly and writes the clean
  silver tables; gold is built from silver.
- **Why it is attractive:** one table fewer and less storage; the full rebuild writes less.
- **Why rejected:** the expensive and fragile part, reading thousands of small files with two
  eras of schemas, would sit inside every cleaning rerun. When a business rule changes (and
  ADR-002's definitions are exactly the kind that change), we would re-read and re-check the
  raw files instead of re-running the rules on a compact, already-typed table. It also mixes
  "did we read the source correctly?" with "did we clean it correctly?" in one step, so when
  a count is off we cannot tell which went wrong.

### Alternative C: curated layers as plain Parquet folders instead of Iceberg tables

- **How it would work:** the same three layers, written as partitioned Parquet directories.
- **Why it is attractive:** no table format to learn; every tool reads Parquet.
- **Why rejected:** the brief requires Iceberg tables in `lake`, and the reasons behind that
  matter here: rewriting one month in a Parquet folder is not atomic (a failed job leaves a
  half-written month that readers see), there is no history to show Finance the
  before/after of corrections, and no way to roll back a bad load. Adding a column (the
  correction reason) is a table-metadata change in Iceberg, not a rewrite.

## Consequences

- **What this buys:**
  - A count at every boundary (raw → bronze → silver → gold), so every row of the
    reconciliation is accounted for and a wrong number can be traced to the step that caused it.
  - Rule changes re-run from bronze, not from the raw files.
  - New business questions are new gold tables built from silver; the cleaning is done once,
    so every table gives the same revenue.
  - Each problem has one home: reading problems (F-04 types, F-07) in bronze, meaning problems
    (F-01, F-02, F-03, F-05, F-06, F-08) in silver.
- **What this costs:**
  - The data is stored about three times (raw, bronze, silver) plus gold. At ~2 GB of raw that
    is a few GB on an ordinary disk.
  - The full rebuild writes bronze and silver before gold, which uses part of the 20-minute
    budget. To be measured.
  - More tables to maintain (snapshot expiry, compaction): the maintenance job covers all layers.
- **What it costs the client if I am wrong:** if the bronze step is not worth it, the cost is
  runtime and disk, not wrong numbers: the rebuild is slower than it needs to be. If we had
  skipped layers and been wrong, the cost would be revenue figures nobody can trace or
  reconcile, which is the problem the client already has.
- **What would make me revisit this:**
  - The bronze write taking a large share of the 20-minute rebuild with no reprocess benefit.
  - Silver turning out cheap enough to rebuild straight from raw within the 3-minute
    one-month target, making bronze redundant.

## What this survives

- **The 90-day by day and category requirement:** a new gold table built from silver; history
  is not rebuilt.
- **The correction-reason column:** added to the silver and gold schemas as a metadata change;
  existing rows are not rewritten.
- **A month re-exported or a late file arriving:** bronze loads that month again, and silver
  and gold recompute only the affected month (the single-month reprocess).
- **A changed business definition** (for example, how pending orders count): silver and gold
  are rebuilt from bronze without re-reading the raw files.
- **A bad load:** each layer rolls back to its previous snapshot; the raw evidence is never
  at risk because nothing writes to it.
- **A disagreement about a number:** the row counts at each boundary, and the table history,
  show where it came from.
