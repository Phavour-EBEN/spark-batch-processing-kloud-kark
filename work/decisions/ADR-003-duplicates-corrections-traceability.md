# ADR-003: Latest export wins, corrections set the value with their reason kept, and every change is traceable

- **Status:** Accepted
- **Date:** 2026-12-24
- **Decision owner:** Data engineer (Phavour-EBEN)

## Context

Some rows arrive more than once, and some arrive wrong and are corrected later:

- **November 2025 orders exported twice** (F-02): every line of the 2 Dec 2025 export appears
  again in the re-export of 5 Jan 2026 (220,811 lines, full history). The copies are identical
  except the export time and, for 563 lines (dev), the status: the re-export carries the final
  status (pending → delivered, cancelled or returned).
- **Four days of clickstream sent twice** (F-08): 429,495 events of 9–12 Feb 2026 appear in
  their normal folders and again in one re-send file; every pair identical.
- **Finance's correction list** (F-05, F-06): columns `order_id`, `line_no`,
  `correct_discount_ghs`, `reason`, `raised_on`; 1,891 rows (full). On the dev copy, 28 valid
  rows restore the app discounts of flash sale FS2603A; 2 rows are exact duplicates; 5
  "customer complaint refund" rows point at orders that exist in no export.

And two requirements make history matter:

- Finance will want to see the **before and after** of every corrected number, and why.
- A **reason column** on corrections is an announced requirement change; it must land without
  rebuilding history.

Marketing and Finance disagree about promotions. When a revenue figure differs from an older
report, the first question will be "what did you change, and on what grounds?". The answer
must be a query, not a memory.

## Decision

In the bronze-to-silver step (ADR-001), each order line is kept **from its latest export**,
each event **once, only if its copies are identical**, and Finance's corrections **set** the
discount to the corrected value on the matching line, keeping the recorded value and the
reason beside it; corrections that cannot be applied are **quarantined, not dropped**, and every
write records who, what, when and why.

### Rules

| Situation | Rule | If the rule cannot be applied |
|---|---|---|
| Same order line `(order_id, line_no)` in several exports | Keep the copy from the **latest export**; it carries the latest status. | — (always applicable) |
| Same event `event_id` delivered more than once | Keep **one** copy (the earliest delivered) **if all copies are identical** in every column except the file they came from. | Copies differ: **the build fails** and names the ids. A difference means a real problem, not a duplicate. |
| Correction rows that are exact duplicates | Count them once. | — |
| Two different corrections for the same line | Latest `raised_on` wins. | Same `raised_on`, different values: both **quarantined**, the line keeps its recorded discount, Finance is asked. |
| Correction matching an order line | **Set** `discount = correct_discount_ghs`. The recorded discount, the reason and `raised_on` stay on the line. | — |
| Correction matching no order line | Not applied. | **Quarantined** with the reason "no matching order line", reported to Finance (F-06: five refunds). |

Corrections are applied **after** deduplication, to the surviving line.

### Traceability: what is recorded

1. **On every silver order line:** `discount_recorded`, `discount` (the value used),
   `corrected` (yes/no), `correction_reason`, `correction_raised_on`; and its lineage:
   source file, export date, load run. The before and after of a correction live on the same
   row, so Adwoa's SQL sees them without joining anything.
2. **Quarantine table** `lake.audit.rejected_corrections`: every correction not applied, with
   the reason and the run that rejected it. This is the list that goes back to Finance.
3. **Run table** `lake.audit.pipeline_runs`: one row per job run, with:
   - run id, job, scope (full rebuild or a month);
   - start, end and outcome;
   - git commit of the code;
   - rows read, written, and removed **per reason** (older export copy, identical event copy,
     duplicate correction, rejected correction);
   - the snapshot each table moved to.
4. **Snapshot notes:** every write to a `lake` table tags its Iceberg snapshot with the job,
   the run id, the scope and the reason (for example `monthly reprocess 2025-11`). Iceberg
   already records when and what kind of change; this adds who and why.
5. **Checks after every build, before the run counts as successful:**
   - no `(order_id, line_no)` and no `event_id` twice in silver;
   - silver = bronze − the removals counted per reason (the reconciliation equations);
   - no promotion and channel pair with 100% zero discounts left (F-05's pattern).

   A failed check stops the run; readers keep seeing the previous snapshot.

Removed duplicate rows are not copied anywhere: bronze keeps every copy, the rule that
removed them is in the code at the commit recorded in the run table, and the counts are in the
run table. Rejected corrections are copied to quarantine because someone (Finance) has to act on
them.

### Implementation note (2026-12-25)

The run table is built as an **append-only log with two rows per run**: a `started` row when
the run begins and a `succeeded` or `failed` row when it ends, sharing the run id; the end row
carries the metrics and, on failure, the error. Rows are never updated. A run with a `started`
row and no end row is a run that was killed. This carries out the decision above ("one row per
pipeline run, with start, end and outcome") in a form that needs no updates and records a crash
by itself; the decision is unchanged. Built in `work/jobs/common.py` (`Run`, `publish`).

## Alternatives considered

### Alternative A: keep the first export of each order line

- **How it would work:** the earliest copy of a line wins; later exports only add new lines.
- **Why it is attractive:** "first seen" is simple and stable: a line never changes after it
  first lands.
- **Why rejected:** the re-export exists **because** statuses changed: 563 lines (dev) moved
  from pending to their final status. Keeping the first copy throws away the better
  information and keeps November more "pending" than any other month.

### Alternative B: remove event duplicates by `event_id` alone

- **How it would work:** keep one row per `event_id`, whatever the copies contain.
- **Why it is attractive:** one line of code; today every pair is identical anyway.
- **Why rejected:** if a future resend ever carries **different** content under the same id
  (a corrected price, a changed time), silently keeping one copy hides it. Requiring identical
  copies costs one comparison and turns a silent error into a loud one.

### Alternative C: overwrite the discount in place

- **How it would work:** apply the correction to the discount column; nothing else changes.
- **Why it is attractive:** the table looks exactly like the source; no extra columns.
- **Why rejected:** the before and after disappear from the table. Iceberg's history could
  still show the old snapshot, but only as a whole-table comparison, not "this line, this
  reason". Finance's question "what did you change and why?" would need an engineer.

### Alternative D: corrections as separate adjustment rows (accounting style)

- **How it would work:** the original line stays untouched; each correction is a new row with
  the difference (like a journal entry), and revenue = lines + adjustments.
- **Why it is attractive:** strictly append-only, which is how accountants keep books.
- **Why rejected:** every query must remember to add the adjustments; any query that forgets
  (Adwoa's next ad-hoc SQL) reports uncorrected revenue with no warning. Keeping both values
  on the same row gives the same audit trail without that trap.

### Alternative E: an audit trail in log files

- **How it would work:** each job writes what it did to a text log.
- **Why it is attractive:** no extra tables; every job already prints progress.
- **Why rejected:** logs are written for engineers, are not queryable next to the data, and a
  killed job cannot log its own end. A run table in `lake` can be joined to the data it
  describes, and a run row without an end time is itself the evidence of a failed run.

## Consequences

- **What this buys:**
  - Black Friday 2025 counted once, with final statuses; February traffic counted once.
  - Finance's corrections applied exactly once, even if the list arrives again or contains
    duplicates: setting a value twice gives the same result as setting it once.
  - Every corrected line answers "before, after, why, when" by itself; every removed row is
    counted by reason; every table version says which run made it and why.
  - The correction-reason requirement is largely met by design: the reason is carried from
    Finance's list onto the line.
- **What this costs:**
  - Extra columns on silver order lines and two small audit tables to maintain.
  - The identical-copy check on events and the post-build checks add runtime to every build
    (to be measured against the 20-minute target).
  - A build can now **fail** on data it would previously have accepted (differing copies,
    broken reconciliation). That is the intent, and the recovery runbook must cover it.
- **What it costs the client if I am wrong:**
  - If an older export were sometimes more correct than a later one, "latest wins" would
    replace good data with worse. Nothing so far suggests it; the run table shows which export
    every line came from, so it can be traced.
  - If a quarantined correction was real (the five refunds may come from another system),
    revenue is overstated by its amount until Finance answers. It is listed, not lost.
- **What would make me revisit this:**
  - A re-export that is partial or carries errors.
  - Finance sending corrections as adjustments (amounts to subtract) instead of correct values.
  - Event copies that differ.
  - The audit tables or checks costing a noticeable part of the time budget.

## What this survives

- **The correction-reason requirement:** the reason is already a column on silver lines; if
  the business wants it in gold or in a different form, it is a schema change, not a rebuild.
- **A new correction list, or the same list again:** applying it sets the same values; only
  genuinely new or changed corrections change anything, and the run table records it.
- **Another re-export of any month:** latest export wins; a monthly reprocess of that month
  replaces its lines.
- **A bad load or a failed check:** the run stops, the previous snapshot stays current; the
  run table shows the failed run and the counts it reached.
- **"Why does your November revenue differ from the old report?":** 220,811 older copies
  removed (counted in the run table), statuses from the 5 Jan 2026 export, corrections listed
  line by line with Finance's reason.
