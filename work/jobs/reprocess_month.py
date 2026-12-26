"""Reprocess one month of the curated history from the raw exports, leaving every other month untouched.

When: a month's raw exports were re-delivered or a run for that month went wrong
(runbooks/recovery.md). The rules are the full jobs' own functions, so a month rebuilt here equals
the same month of a full rebuild (tested: work/tools/compare_month.py).

What "month M" means for each table (each is stored by month, ADR-004):
  bronze clickstream_legacy/platform  arrival month M: the raw folders of M, re-read and audited
  bronze order_lines                  export month M: the raw folders of M, re-read and audited
  silver events                       events that happened in M. They arrive in M or M+1, never
                                      later (F-09), so bronze arrivals of M and M+1 hold every copy
  silver order_lines                  lines placed in M (after the app clock fix), the latest export
                                      of each winning over every export of that line
  gold hourly_activity                the hours of M
  gold promo_performance              rebuilt whole from hourly_activity: 146 rows, seconds, and
                                      its comparison days cross month borders
Products, promotions and Finance's corrections are whole-history reference files: a change to
them needs the full rebuild.

How "untouched" is guaranteed: each table is written on a branch replacing only the partitions
the new rows fall in (common.stage, replace="partitions"); before going live, the branch's own
snapshot summary must show exactly one changed partition, and every check runs on the month.
The layers go live one after another, as in the full pipeline: if silver fails its checks,
bronze's month is already live (and audited against the raw files), silver and gold are
unchanged, and running the same command again is safe.

Usage: work/tools/run_job.sh reprocess_month full --month 2026-03
"""
import argparse
import datetime as dt
import time

from pyspark.sql import functions as F
from pyspark.sql.functions import partitioning as P

import bronze as B
import gold as G
import silver as S
from common import (AuditFailed, NO_SHUFFLE_WRITE, Run, changed_partitions, get_spark, namespace,
                    promote, stage)

DAY = dt.timedelta(days=1)


def month_range(month):
    """'2026-03' -> (date(2026, 3, 1), date(2026, 4, 1))"""
    start = dt.date.fromisoformat(f"{month}-01")
    return start, (start + 32 * DAY).replace(day=1)


def between(col, start, end):
    return (F.col(col) >= F.lit(start)) & (F.col(col) < F.lit(end))


def ts(day):
    return F.lit(day).cast("timestamp")              # midnight UTC (session time zone)


def require_by_month(spark, table):
    """Replacing partitions only works on a table whose every file belongs to a month partition;
    on an unpartitioned table it would replace the whole table. Checked before anything is written."""
    if not spark.catalog.tableExists(table):
        raise AuditFailed(f"{table} does not exist: run the full rebuild first")
    files = spark.table(f"{table}.files")
    fields = files.schema["partition"].dataType.fieldNames() if "partition" in files.columns else []
    if not fields:
        raise AuditFailed(f"{table} is not partitioned by month (gold.hourly_activity: run "
                          f"work/tools/migrate_002_hourly_by_month.py)")
    unplaced = files.where(" OR ".join(f"partition.{f} IS NULL" for f in fields)).count()
    if unplaced:
        raise AuditFailed(f"{table}: {unplaced} file(s) written before it was partitioned; "
                          f"finish migrate_002 first")


def one_partition(spark, table, run, failures):
    n = changed_partitions(spark, table, run)
    if n != 1:
        failures.append(f"{table}: the staged version changes {n} partitions, not exactly 1")


def go_live(spark, tables, run, failures, layer):
    if failures:
        raise AuditFailed(f"{layer}: {len(failures)} check(s) failed; this layer was not changed, "
                          f"the branches audit_{run.id} are kept for inspection:\n  " + "\n  ".join(failures))
    for table in tables:
        promote(spark, table, run)


# ---- bronze: month M's raw folders ----------------------------------------------------------

def reprocess_bronze(spark, root, bronze, month, start, end, run, stats):
    try:
        inventory = B.check_files(root, month)        # unknown schema in a new export: stop here
        tables = B.build_tables(spark, root, inventory, run.id)
        for name, (df, spec, date_col) in tables.items():
            t = time.time()
            table = f"{bronze}.{name}"
            expected = {f: n for fs in inventory[name].values() for f, n in fs.items()}
            options = NO_SHUFFLE_WRITE if name in B.NO_SHUFFLE_TABLES else None
            B.use_packing(spark, name)
            staged = stage(df, table, run, f"reprocess month {month}", spec, options, replace="partitions")
            # the per-file audit of the full load, on the month only
            rows = B.counts_match(expected, date_col)(staged.where(between(date_col, start, end)))
            failures = []
            one_partition(spark, table, run, failures)
            go_live(spark, [table], run, failures, f"bronze {name}")
            stats[f"bronze.{name}.files"], stats[f"bronze.{name}.rows"] = len(expected), rows
            print(f"    bronze {name:22} {len(expected):>6,} files {rows:>12,} rows = raw  ({time.time() - t:.1f}s)")
    finally:
        B.use_packing(spark, None)                    # silver reads bronze with the default packing


# ---- silver: events that happened in M, lines placed in M -----------------------------------

def reprocess_silver(spark, bronze, silver, month, start, end, run, stats):
    reason = f"reprocess month {month}"
    after_next = month_range(end.strftime("%Y-%m"))[1]
    unified = S.unify_events(spark, bronze)
    events = (unified.where(between("_arrival_date", start, after_next))     # partitions M, M+1
                     .where((F.col("event_ts") >= ts(start)) & (F.col("event_ts") < ts(end))))
    stats["bronze.events"] = events.count()
    # events of M-1 that arrived in M: they belong to M-1's silver, which this run leaves alone
    stats["events.previous_month_arrived_in_month"] = (
        unified.where(between("_arrival_date", start, end)).where(F.col("event_ts") < ts(start)).count())
    ev = S.build_events(spark, bronze, run.id, stats, events=events)

    # every export copy of every line that may belong to M: the app clock fix moves an order back
    # at most one hour, so its recorded time lies in [start of M, end of M + 1 hour)
    raw = spark.table(f"{bronze}.order_lines")
    recorded = F.col("order_ts").cast("timestamp")
    keys = (raw.where((recorded >= ts(start)) & (recorded < ts(end) + F.expr("INTERVAL 1 HOUR")))
               .select(*S.LINE_KEY).distinct())
    lines, _ = S.build_order_lines(spark, bronze, run.id, stats,
                                   raw=raw.join(keys, S.LINE_KEY, "left_semi"))
    lines = lines.where(between("order_date", start, end))

    t = time.time()
    s_ev = stage(ev, f"{silver}.events", run, reason, [P.months("event_date")], S.EVENTS_WRITE,
                 replace="partitions")
    s_ol = stage(lines, f"{silver}.order_lines", run, reason, [P.months("order_date")], None,
                 replace="partitions")
    print(f"    silver staged ({time.time() - t:.1f}s)")

    t = time.time()
    failures = []
    ev_m, ol_m = s_ev.where(between("event_date", start, end)), s_ol.where(between("order_date", start, end))
    r = ev_m.agg(F.count("*").alias("rows"), F.sum(F.col("event_ts").isNull().cast("int")).alias("no_ts")).first()
    expected = stats["bronze.events"] - stats["events.removed_identical_copies"]
    stats["silver.events"] = r["rows"]
    if r["rows"] != expected:
        failures.append(f"events: {r['rows']:,} rows in {month}, expected bronze - removed = {expected:,}")
    if r["no_ts"]:
        failures.append(f"events: {r['no_ts']:,} rows without event time")
    candidates = S.repeated_fingerprints(ev_m, "event_id", r["rows"]).cache()
    if candidates.count():
        repeated = (S.having_fingerprint(ev_m, "event_id", candidates, "left_semi")
                    .groupBy("event_id").count().where("count > 1").count())
        if repeated:
            failures.append(f"events: {repeated:,} event ids appear more than once")
    candidates.unpersist()

    r = ol_m.agg(F.count("*").alias("rows"), F.countDistinct(*S.LINE_KEY).alias("keys"),
                 F.sum((F.col("corrected") & F.col("correction_reason").isNull()).cast("int")).alias("no_reason"),
                 F.sum(F.col("corrected").cast("int")).alias("corrected")).first()
    stats["silver.order_lines"], stats["silver.corrected_lines"] = r["rows"], r["corrected"] or 0
    if r["keys"] != r["rows"]:
        failures.append(f"order lines: {r['rows'] - r['keys']:,} lines appear more than once in {month}")
    if r["no_reason"]:
        failures.append(f"order lines: {r['no_reason']:,} corrected lines without a reason")
    elsewhere = (s_ol.where(~between("order_date", start, end))
                 .join(ol_m.select(*S.LINE_KEY), S.LINE_KEY, "left_semi").count())
    if elsewhere:
        failures.append(f"order lines: {elsewhere:,} lines of {month} also stored in another month; "
                        f"their order time changed, reprocess that month too")

    # F-01 on the month: app orders against their purchase click (clicks a day either side too)
    clicks = (s_ev.where(between("event_date", start - DAY, end + DAY)).where("event_type = 'purchase'")
              .groupBy("order_id").agg(F.max("event_ts").alias("buy_ts")))
    app = ol_m.where("channel = 'app'").select("order_id", "order_ts").distinct().join(clicks, "order_id")
    gap = F.col("order_ts").cast("long") - F.col("buy_ts").cast("long")
    r = app.agg(F.sum(gap.between(3540, 3720).cast("int")).alias("late"),
                F.sum((gap < 0).cast("int")).alias("before_click")).first()
    stats["check.app_orders_hour_late"] = r["late"] or 0
    if r["late"]:
        failures.append(f"app clock: {r['late']:,} app orders still ~1 hour after their purchase event")
    if r["before_click"]:
        failures.append(f"app clock: {r['before_click']:,} app orders earlier than their purchase event")

    for table in (f"{silver}.events", f"{silver}.order_lines"):
        one_partition(spark, table, run, failures)
    print(f"    silver checks ({time.time() - t:.1f}s)")
    go_live(spark, [f"{silver}.events", f"{silver}.order_lines"], run, failures, "silver")


# ---- gold: the month's hours, then the promotion table --------------------------------------

def reprocess_gold(spark, silver, gold, month, start, end, run, stats):
    reason = f"reprocess month {month}"
    events = spark.table(f"{silver}.events").where(between("event_date", start, end))
    lines = spark.table(f"{silver}.order_lines").where(between("order_date", start, end))
    staged = {"hourly_activity": stage(G.hourly_activity(spark, silver, run.id, events, lines),
                                       f"{gold}.hourly_activity", run, reason, G.hourly_partitions(),
                                       replace="partitions")}
    staged["promo_performance"] = stage(G.promo_performance(spark, silver, staged["hourly_activity"], run.id),
                                        f"{gold}.promo_performance", run, reason)
    failures = G.check_gold(spark, silver, staged, stats, month=(start, end))
    one_partition(spark, f"{gold}.hourly_activity", run, failures)
    go_live(spark, [f"{gold}.{name}" for name in staged], run, failures, "gold")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--env", required=True)
    ap.add_argument("--data", required=True, help="root folder of the raw exports")
    ap.add_argument("--code-version", required=True)
    ap.add_argument("--month", required=True, help="YYYY-MM")
    args = ap.parse_args()
    root = args.data.rstrip("/")
    start, end = month_range(args.month)

    spark = get_spark(f"reprocess-{args.env}-{args.month}")
    bronze, silver, gold = (namespace(args.env, x) for x in ("bronze", "silver", "gold"))
    run = Run(spark, args.env, "reprocess", f"month {args.month}", args.code_version)
    stats = run.metrics
    run.start()
    print(f"run {run.id}  env={args.env}  month={args.month}  code={args.code_version}")
    t_run = time.time()
    try:
        for table in (f"{bronze}.order_lines", f"{bronze}.clickstream_platform", f"{bronze}.clickstream_legacy",
                      f"{silver}.events", f"{silver}.order_lines", f"{gold}.hourly_activity"):
            require_by_month(spark, table)
        for layer, step in (("bronze", lambda: reprocess_bronze(spark, root, bronze, args.month, start, end, run, stats)),
                            ("silver", lambda: reprocess_silver(spark, bronze, silver, args.month, start, end, run, stats)),
                            ("gold", lambda: reprocess_gold(spark, silver, gold, args.month, start, end, run, stats))):
            t = time.time()
            step()
            stats[f"{layer}.seconds"] = round(time.time() - t)
            print(f"{layer} month {args.month} live ({time.time() - t:.1f}s)")
        print(f"  events {stats['silver.events']:,} (bronze copies {stats['bronze.events']:,}, identical re-sends "
              f"removed {stats['events.removed_identical_copies']:,}); order lines {stats['silver.order_lines']:,} "
              f"({stats['silver.corrected_lines']:,} corrected)")
        if stats["events.previous_month_arrived_in_month"]:
            prev = (start - DAY).strftime("%Y-%m")
            print(f"  note: {stats['events.previous_month_arrived_in_month']:,} events of {prev} arrived in "
                  f"{args.month}; if {args.month}'s raw files changed, reprocess {prev} too")
        stats["total.seconds"] = round(time.time() - t_run)
        run.succeed()
        print(f"succeeded in {time.time() - t_run:.1f}s")
    except Exception as e:
        stats["total.seconds"] = round(time.time() - t_run)
        run.fail(f"{type(e).__name__}: {e}")
        print(f"FAILED after {time.time() - t_run:.1f}s: {type(e).__name__}: {e}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
