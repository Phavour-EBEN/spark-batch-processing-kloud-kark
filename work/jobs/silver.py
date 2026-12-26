"""Silver: one row per real event and per real order line, cleaned by written rules.

ADR-001 (layers), ADR-002 (definitions), ADR-003 (duplicates, corrections, traceability).
Reads only bronze. Each rule below names the finding it handles.

  events        one vocabulary, prices in whole pesewas, one way to write "anonymous", UTC instants (F-04);
                re-sent copies removed only when identical to the first copy (F-08)
  order_lines   latest export of each line wins (F-02); customer id as a number (F-07);
                app clock moved back one hour inside the affected period (F-01);
                Finance's corrections set the discount, recorded value and reason kept (F-05, F-06)
  rejected corrections go to the audit namespace for Finance (F-06)

All tables are staged on branches, every check runs on the staged versions, and only if all
pass do they go live together; otherwise nothing changes and the branches stay for inspection.

Usage: work/tools/run_job.sh silver dev
"""
import argparse
import time

from pyspark.sql import Window, functions as F
from pyspark.sql.functions import partitioning as P

from common import AuditFailed, NO_SHUFFLE_WRITE, Run, get_spark, namespace, promote, stage

# F-01: the app clock ran one hour fast from true midnight 1 Mar 2025 to true midnight
# 1 May 2026. Found on dev bronze (2026-12-25), edges confirmed on the full history: the
# recorded hour 1 Mar 2025 00:00-01:00 is empty (the clock jumped forward), and the recorded
# hour 1 May 2026 00:00-01:00 happened twice: late orders truly placed 30 Apr 23:xx and on-time
# orders truly placed 1 May 00:xx. In that doubled hour the recorded time cannot tell them
# apart, so each order is judged by its purchase event, the reference clock (ADR-002).
# The clock check in check_all() re-tests the whole rule on every build.
APP_CLOCK_LATE_FROM = "2025-03-01 00:00:00"
APP_CLOCK_LATE_UNTIL = "2026-05-01 00:00:00"
DOUBLED_HOUR_END = "2026-05-01 01:00:00"
# purchase clicks of 30 Apr 22:00 - 1 May 01:00 arrive in April or May 2026 (F-09)
CLICKS_ARRIVE_FROM, CLICKS_ARRIVE_UNTIL = "2026-04-01", "2026-05-31"

# F-04 / ADR-002: one event vocabulary across both storefronts. Unknown names fail the build.
EVENT_TYPES = {
    "legacy":   {"page_view": "view", "cart_add": "cart_add", "purchase": "purchase",
                 "search": "search", "wishlist": "wishlist"},
    "platform": {"view": "view", "add_to_cart": "cart_add", "purchase": "purchase",
                 "search": "search", "wishlist": "wishlist"},
}

# Write silver.events without Iceberg's shuffle by month. Bronze is stored by arrival month and
# 99.5% of events arrive in the month they happened, the rest in the next month (measured on the
# full history, 2026-12-26), so each task's rows already belong to one month, plus a few to the
# month before: each task writes one large file per month it meets instead of every row crossing
# the network first. fanout keeps one file open per month within a task (here usually two).
EVENTS_WRITE = NO_SHUFFLE_WRITE

LINE_KEY = ["order_id", "line_no"]
LINE_MONEY = "decimal(14,2)"
FINGERPRINTS_PER_PARTITION = 1_000_000


def fingerprint(col):
    """A 64-bit hash of a column: 8 bytes to shuffle instead of a 36-character id."""
    return F.xxhash64(col)


def repeated_fingerprints(df, col, rows):
    """Fingerprints of `col` values that appear more than once, as a one-column `_fp` table.

    Two ideas (runtime_report.md, tuning):
    - Event ids are almost all unique, so Spark's usual pre-aggregation inside each task merges
      nothing and only builds a huge in-memory table that spills. Spreading the keys by hash
      into partitions first means the counting happens after the shuffle, in pieces that fit.
    - Only the 8-byte fingerprint is shuffled, not the id. Two different ids can share a
      fingerprint (about 3 chances in 10,000 per build at 107 million ids), so every result is
      a candidate; callers decide on the real ids, and a collision then changes nothing.
    """
    parts = max(8, rows // FINGERPRINTS_PER_PARTITION)
    return (df.select(fingerprint(col).alias("_fp")).repartition(parts, "_fp")
              .groupBy("_fp").count().where("count > 1").select("_fp"))


def having_fingerprint(df, col, fingerprints, how):
    """Rows of `df` whose `col` fingerprint is ("left_semi") or is not ("left_anti") in the set."""
    return (df.withColumn("_fp", fingerprint(col))
              .join(F.broadcast(fingerprints), "_fp", how).drop("_fp"))


def describe(spark, text):
    """Name the next Spark jobs in the UI, so each job points back to a step of this file."""
    spark.sparkContext.setJobDescription(f"silver: {text}")


# ---- events ---------------------------------------------------------------------------------

def unify_events(spark, bronze):
    """Both storefronts in one shape (F-04). Nothing removed yet."""
    def vocab(platform):
        return F.create_map(*[F.lit(x) for pair in EVENT_TYPES[platform].items() for x in pair])

    def shape(table, platform, ts, price, customer, app_version):
        return spark.table(f"{bronze}.{table}").select(
            "event_id", "session_id", customer.alias("customer_id"), "product_id",
            F.try_element_at(vocab(platform), F.col("event_type")).alias("event_type"),
            F.col("event_type").alias("event_type_raw"),
            ts.alias("event_ts"), price.alias("price_pesewas"),
            "device", "city", "referrer", "order_id", app_version.alias("app_version"),
            F.lit(platform).alias("platform"), "_source_file", "_arrival_date")

    legacy = shape("clickstream_legacy", "legacy",
                   ts=F.col("event_ts").cast("timestamp"),   # wall clock read as UTC: Ghana is UTC+0
                   # cedis -> whole pesewas. Event prices stay integers: exact, and far cheaper
                   # per row than decimal division (runtime_report.md, cost breakdown; ADR-002 note)
                   price=F.round(F.col("price_ghs") * 100).cast("long"),
                   customer=F.col("customer_id"),            # anonymous already empty
                   app_version=F.lit(None).cast("string"))
    platform = shape("clickstream_platform", "platform",
                     ts=F.col("event_ts"),
                     price=F.col("price_pesewas"),
                     customer=F.when(F.col("customer_id") == 0, F.lit(None).cast("long"))
                                .otherwise(F.col("customer_id")),
                     app_version=F.col("app_version"))
    return legacy.unionByName(platform)


def build_events(spark, bronze, run_id, stats, events=None):
    """`events`: the unified bronze rows to clean; default all of them (the single-month
    reprocess passes one month's events, with every copy of each, see reprocess_month.py)."""
    events = unify_events(spark, bronze) if events is None else events

    describe(spark, "events - check every event name is known")
    unknown = [r[0] for r in events.where(F.col("event_type").isNull())
               .select("event_type_raw").distinct().limit(20).collect()]
    if unknown:
        raise AuditFailed(f"unknown event names, add them to EVENT_TYPES deliberately: {unknown}")

    # F-08: find candidate duplicates cheaply (only 8-byte fingerprints move), then decide on
    # the real event ids, only for those rows. An id that merely shares a fingerprint has one
    # copy, rank 1 and one version, so it is kept unchanged.
    describe(spark, "events - find event ids delivered more than once")
    dup_fps = repeated_fingerprints(events, "event_id", stats["bronze.events"]).cache()
    dup_fps.count()

    content = [c for c in events.columns if not c.startswith("_")]     # all but lineage
    every_copy = Window.partitionBy("event_id")
    first_copy = every_copy.orderBy("_arrival_date", "_source_file")
    dups = (having_fingerprint(events, "event_id", dup_fps, "left_semi")
            .withColumn("_version", F.xxhash64(*content))
            .withColumn("_versions", F.size(F.collect_set("_version").over(every_copy)))
            .withColumn("_copies_received", F.count("*").over(every_copy).cast("int"))
            .withColumn("_rank", F.row_number().over(first_copy))
            .cache())

    describe(spark, "events - are the duplicated copies identical?")
    differing = [r[0] for r in dups.where("_versions > 1").select("event_id").distinct().limit(20).collect()]
    if differing:
        raise AuditFailed(f"copies of these event ids differ, so they are not plain re-sends "
                          f"(ADR-003); investigate before building: {differing}")
    stats["events.removed_identical_copies"] = dups.where("_rank > 1").count()
    stats["events.duplicated_ids"] = dups.where("_rank = 2").count()   # ids with 2+ copies

    singles = (having_fingerprint(events, "event_id", dup_fps, "left_anti")
               .withColumn("_copies_received", F.lit(1)))
    # the kept copies come out of a shuffle by event id, spread over many partitions and every
    # month; gathered into one partition they make one small file per month, not hundreds
    kept = dups.where("_rank = 1").drop("_version", "_versions", "_rank").coalesce(1)
    return (singles.unionByName(kept)
            .withColumn("event_date", F.to_date("event_ts"))
            .withColumn("_run_id", F.lit(run_id))
            .select(*content[:6], "event_ts", "event_date", *[c for c in content[6:] if c != "event_ts"],
                    "_arrival_date", "_source_file", "_copies_received", "_run_id"))


# ---- order lines and corrections ------------------------------------------------------------

def build_order_lines(spark, bronze, run_id, stats, raw=None):
    """`raw`: the bronze export copies to clean; default all of them (the single-month
    reprocess passes every copy of the lines that may belong to its month)."""
    raw = spark.table(f"{bronze}.order_lines") if raw is None else raw

    # F-07: convert the customer id only after checking every value has the expected shape
    describe(spark, "orders - check customer id shapes")
    v1 = (F.col("_schema_version") == 1) & F.col("customer_id").rlike(r"^\d+$")
    v2 = (F.col("_schema_version") == 2) & F.col("customer_id").rlike(r"^C\d{7}$")
    bad = raw.where(F.col("customer_id").isNotNull() & ~(v1 | v2))
    examples = [r[0] for r in bad.select("customer_id").distinct().limit(10).collect()]
    if examples:
        raise AuditFailed(f"customer ids of an unexpected shape (F-07), e.g. {examples}")

    # F-02 / ADR-003: the latest export of each line wins, since it carries the latest status
    describe(spark, "orders - keep the latest export of each line")
    every_copy = Window.partitionBy(*LINE_KEY)
    latest_first = every_copy.orderBy(F.desc("_export_date"), F.desc("exported_at"), F.desc("_source_file"))
    ranked = (raw.withColumn("_rank", F.row_number().over(latest_first))
                 .withColumn("_copies_received", F.count("*").over(every_copy).cast("int"))
                 .cache())
    stats["orders.removed_older_export_copies"] = ranked.where("_rank > 1").count()
    lines = ranked.where("_rank = 1")

    # F-01: app clock one hour late inside the period; the recorded time is kept
    recorded = F.col("order_ts").cast("timestamp")
    ts = lambda s: F.lit(s).cast("timestamp")
    app = F.col("channel") == "app"
    in_doubled_hour = app & (recorded >= ts(APP_CLOCK_LATE_UNTIL)) & (recorded < ts(DOUBLED_HOUR_END))
    # purchase clicks around the doubled hour only: a tiny set, broadcast to every task
    describe(spark, "orders - purchase clicks around the end of the app clock fault")
    # only the arrival months that can hold them (F-09: events arrive at most 4 days late), so
    # Iceberg reads two months of bronze instead of all of it
    clicks = (unify_events(spark, bronze)
              .where(F.col("_arrival_date").between(F.lit(CLICKS_ARRIVE_FROM).cast("date"),
                                                    F.lit(CLICKS_ARRIVE_UNTIL).cast("date")))
              .where((F.col("event_type") == "purchase")
                     & F.col("event_ts").between(ts("2026-04-30 22:00:00"), ts(DOUBLED_HOUR_END)))
              .groupBy("order_id").agg(F.max("event_ts").alias("_click_ts")))
    lines = lines.join(F.broadcast(clicks), "order_id", "left")
    hour_after_click = (recorded.cast("long") - F.col("_click_ts").cast("long")) >= 1800
    late = ((app & (recorded >= ts(APP_CLOCK_LATE_FROM)) & (recorded < ts(APP_CLOCK_LATE_UNTIL)))
            | (in_doubled_hour & F.coalesce(hour_after_click, F.lit(False))))
    lines = lines.select(
        *LINE_KEY,
        F.when(F.col("_schema_version") == 2, F.substring("customer_id", 2, 7))
         .otherwise(F.col("customer_id")).cast("long").alias("customer_id"),
        "product_id", "quantity", "unit_price_ghs",
        F.col("discount_ghs").alias("discount_recorded_ghs"), "promo_code",
        F.when(late, recorded - F.expr("INTERVAL 1 HOUR")).otherwise(recorded).alias("order_ts"),
        recorded.alias("order_ts_recorded"), late.alias("clock_corrected"),
        "channel", "city", "status", "exported_at", "_export_date", "_source_file", "_copies_received")

    corrections, rejected = sort_corrections(spark, bronze, lines, run_id, stats)

    # F-05 / ADR-003: a correction SETS the discount; recorded value and reason stay on the line
    lines = (lines.join(F.broadcast(corrections), LINE_KEY, "left")
             .withColumn("discount_ghs", F.coalesce("correct_discount_ghs", "discount_recorded_ghs"))
             .withColumn("corrected", F.col("correct_discount_ghs").isNotNull())
             .withColumn("line_gross_ghs", (F.col("quantity") * F.col("unit_price_ghs")).cast(LINE_MONEY))
             .withColumn("line_net_ghs", (F.col("line_gross_ghs") - F.col("discount_ghs")).cast(LINE_MONEY))
             .withColumn("order_date", F.to_date("order_ts"))
             .withColumn("_run_id", F.lit(run_id)))
    lines = lines.select(
        *LINE_KEY, "customer_id", "product_id", "quantity", "unit_price_ghs",
        "discount_ghs", "discount_recorded_ghs", "corrected", "correction_reason", "correction_raised_on",
        "line_gross_ghs", "line_net_ghs", "promo_code",
        "order_ts", "order_date", "order_ts_recorded", "clock_corrected",
        "channel", "city", "status", "exported_at",
        "_export_date", "_source_file", "_copies_received", "_run_id")
    return lines, rejected


def sort_corrections(spark, bronze, lines, run_id, stats):
    """Split Finance's list into corrections to apply and corrections to reject (ADR-003)."""
    describe(spark, "corrections - sort into applied and rejected")
    raw = spark.table(f"{bronze}.corrections")
    business = ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"]
    stats["corrections.raw"] = raw.count()
    distinct = raw.dropDuplicates(business)
    stats["corrections.exact_duplicates"] = stats["corrections.raw"] - distinct.count()

    per_line = Window.partitionBy(*LINE_KEY)
    distinct = distinct.withColumn("_latest", F.max("raised_on").over(per_line))
    stats["corrections.superseded_by_later"] = distinct.where("raised_on < _latest").count()
    current = (distinct.where("raised_on = _latest")
               .withColumn("_same_day", F.count("*").over(per_line)))

    keys = lines.select(*LINE_KEY)
    single = current.where("_same_day = 1")
    applied = single.join(keys, LINE_KEY, "left_semi")
    rejected = (current.where("_same_day > 1")
                .withColumn("rejection_reason", F.lit("conflicting corrections raised on the same day"))
                .unionByName(single.join(keys, LINE_KEY, "left_anti")
                             .withColumn("rejection_reason", F.lit("no matching order line")))
                .select(*business, "rejection_reason", "_source_file", F.lit(run_id).alias("_run_id")))

    applied = applied.select(*LINE_KEY, "correct_discount_ghs",
                             F.col("reason").alias("correction_reason"),
                             F.col("raised_on").alias("correction_raised_on")).cache()
    stats["corrections.applied"] = applied.count()
    stats["corrections.rejected"] = rejected.count()
    return applied, rejected


# ---- checks on the staged versions (ADR-003) ------------------------------------------------

def check_all(spark, staged, stats):
    """Return a list of failed checks; empty means every staged table may go live."""
    failures = []
    ev, ol = staged["events"], staged["order_lines"]

    describe(spark, "check - events")
    r = ev.agg(F.count("*").alias("rows"),
               F.sum(F.col("event_ts").isNull().cast("int")).alias("no_ts")).first()
    expected = stats["bronze.events"] - stats["events.removed_identical_copies"]
    stats["silver.events"] = r["rows"]
    if r["rows"] != expected:
        failures.append(f"events: {r['rows']:,} rows, expected bronze - removed = {expected:,}")
    # fingerprints first (cheap); only if any repeat, confirm on the real ids of those rows
    candidates = repeated_fingerprints(ev, "event_id", r["rows"]).cache()
    repeated = 0
    if candidates.count():
        repeated = (having_fingerprint(ev, "event_id", candidates, "left_semi")
                    .groupBy("event_id").count().where("count > 1").count())
    candidates.unpersist()
    if repeated:
        failures.append(f"events: {repeated:,} event ids appear more than once")
    if r["no_ts"]:
        failures.append(f"events: {r['no_ts']:,} rows without event time")

    describe(spark, "check - order lines")
    r = ol.agg(F.count("*").alias("rows"),
               F.countDistinct(*LINE_KEY).alias("keys"),
               F.sum((F.col("corrected") & F.col("correction_reason").isNull()).cast("int")).alias("no_reason"),
               F.sum(F.col("corrected").cast("int")).alias("corrected")).first()
    expected = stats["bronze.order_lines"] - stats["orders.removed_older_export_copies"]
    stats["silver.order_lines"] = r["rows"]
    if r["rows"] != expected:
        failures.append(f"order lines: {r['rows']:,} rows, expected bronze - removed = {expected:,}")
    if r["keys"] != r["rows"]:
        failures.append(f"order lines: {r['rows'] - r['keys']:,} lines appear more than once")
    if r["no_reason"]:
        failures.append(f"order lines: {r['no_reason']:,} corrected lines without a reason")
    if r["corrected"] != stats["corrections.applied"]:
        failures.append(f"order lines: {r['corrected']:,} corrected, {stats['corrections.applied']:,} corrections applied")

    describe(spark, "check - no promotion and channel with every discount zero (F-05)")
    calendar = staged["promotions"].select("promo_code")
    zero = (ol.join(calendar, "promo_code", "left_semi")
              .groupBy("promo_code", "channel")
              .agg(F.count("*").alias("lines"), F.sum((F.col("discount_ghs") == 0).cast("int")).alias("zero"))
              .where("zero = lines").collect())
    if zero:
        failures.append("every discount zero for: " + ", ".join(f"{z['promo_code']}/{z['channel']}" for z in zero))

    describe(spark, "check - app orders no longer an hour after their purchase event (F-01)")
    bought = ev.where("event_type = 'purchase'").groupBy("order_id").agg(F.max("event_ts").alias("buy_ts"))
    app = ol.where("channel = 'app'").select("order_id", "order_ts").distinct().join(bought, "order_id")
    gap = F.col("order_ts").cast("long") - F.col("buy_ts").cast("long")
    r = app.agg(F.count("*").alias("orders"), F.sum(gap.between(3540, 3720).cast("int")).alias("late"),
                F.sum((gap < 0).cast("int")).alias("before_click")).first()
    stats["check.app_orders_hour_late"] = r["late"] or 0
    if r["late"]:
        failures.append(f"app clock: {r['late']:,} of {r['orders']:,} app orders still ~1 hour after "
                        f"their purchase event; check APP_CLOCK_LATE_FROM / UNTIL")
    if r["before_click"]:
        failures.append(f"app clock: {r['before_click']:,} app orders now earlier than their purchase "
                        f"event; the correction is applied where it should not be")

    for t in ("products", "promotions"):
        n = staged[t].count()
        stats[f"silver.{t}"] = n
        if n != stats[f"bronze.{t}"]:
            failures.append(f"{t}: {n:,} rows, bronze has {stats[f'bronze.{t}']:,}")
    n = staged["rejected_corrections"].count()
    if n != stats["corrections.rejected"]:
        failures.append(f"rejected corrections: {n:,} staged, {stats['corrections.rejected']:,} rejected")
    return failures


def print_reconciliation(stats):
    s = stats
    print("  reconciliation bronze -> silver")
    print(f"    events       bronze {s['bronze.events']:>11,}  - identical re-sent copies "
          f"{s['events.removed_identical_copies']:>9,}  = silver {s['silver.events']:>11,}")
    print(f"    order lines  bronze {s['bronze.order_lines']:>11,}  - older export copies      "
          f"{s['orders.removed_older_export_copies']:>9,}  = silver {s['silver.order_lines']:>11,}")
    print(f"    corrections  raw {s['corrections.raw']:,} = exact duplicates {s['corrections.exact_duplicates']:,}"
          f" + superseded {s['corrections.superseded_by_later']:,} + rejected {s['corrections.rejected']:,}"
          f" + applied {s['corrections.applied']:,}")
    print(f"    app orders still an hour late after the clock fix: {s['check.app_orders_hour_late']:,}")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--env", required=True)
    ap.add_argument("--data", help="unused: silver reads bronze, not the raw files")
    ap.add_argument("--code-version", required=True)
    ap.add_argument("--scope", default="full", choices=["full"])
    args = ap.parse_args()

    spark = get_spark(f"silver-{args.env}")
    bronze, silver, audit = (namespace(args.env, x) for x in ("bronze", "silver", "audit"))
    run = Run(spark, args.env, "silver", args.scope, args.code_version)
    stats = run.metrics
    run.start()
    print(f"run {run.id}  env={args.env}  {bronze} -> {silver}  code={args.code_version}")
    t_run = time.time()
    try:
        describe(spark, "count bronze")
        stats["bronze.events"] = (spark.table(f"{bronze}.clickstream_legacy").count()
                                  + spark.table(f"{bronze}.clickstream_platform").count())
        for t in ("order_lines", "products", "promotions"):
            stats[f"bronze.{t}"] = spark.table(f"{bronze}.{t}").count()

        t = time.time()
        events = build_events(spark, bronze, run.id, stats)
        lines, rejected = build_order_lines(spark, bronze, run.id, stats)
        products = spark.table(f"{bronze}.products").withColumn("_run_id", F.lit(run.id))
        promotions = spark.table(f"{bronze}.promotions").select(
            "promo_code", "promo_name", "category", "hero_product_id", "discount_pct",
            F.col("starts_at_local").cast("timestamp").alias("starts_at"),   # Ghana local = UTC
            F.col("ends_at_local").cast("timestamp").alias("ends_at"),
            "_source_file", F.lit(run.id).alias("_run_id"))
        print(f"1 rules prepared, duplicates and corrections sorted ({time.time() - t:.1f}s)")

        reason = f"silver {args.scope} build"
        plan = [("events", events, f"{silver}.events", [P.months("event_date")], EVENTS_WRITE),
                ("order_lines", lines, f"{silver}.order_lines", [P.months("order_date")], None),
                ("products", products, f"{silver}.products", [], None),
                ("promotions", promotions, f"{silver}.promotions", [], None),
                ("rejected_corrections", rejected, f"{audit}.rejected_corrections", [], None)]
        staged = {}
        for name, df, table, spec, options in plan:
            t = time.time()
            describe(spark, f"stage {name}")
            staged[name] = stage(df, table, run, reason, spec, options)
            stats[f"{name}.stage_seconds"] = round(time.time() - t)
            print(f"2 staged {table:40} ({time.time() - t:.1f}s)")

        t = time.time()
        failures = check_all(spark, staged, stats)
        print(f"3 checks on the staged versions ({time.time() - t:.1f}s)")
        print_reconciliation(stats)
        if failures:
            raise AuditFailed(f"{len(failures)} check(s) failed; nothing went live, the branches "
                              f"audit_{run.id} are kept for inspection:\n  " + "\n  ".join(failures))
        for name, _, table, _, _ in plan:
            promote(spark, table, run)
        print("4 all checks passed; every table went live together")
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
