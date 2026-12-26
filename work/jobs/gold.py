"""Gold: the tables Nana and Adwoa read, computed from silver only.

ADR-001 (layers), ADR-002 (definitions). Two tables, in two steps:

  hourly_activity    shopper activity and sales per hour and per category ('ALL' = the whole
                     store), with the reseller (customer 100001) on separate rows. This is the one
                     pass over silver's 108 million events; the result is small (under 200,000
                     rows). By-day and by-category questions, such as the last-90-days view, are
                     queries on it, not new passes over the history.
  promo_performance  one row per promotion and slice: the whole store and, for flash sales, also
                     the promotion's own category. Inside the window against the median of the same
                     hours on comparable ordinary days (ADR-002), giving the lift. Computed from
                     hourly_activity, so changing a definition rebuilds it in seconds.

Column groups of promo_performance:
  views, cart_adds, purchases, orders, revenue_net_ghs     shoppers inside the window: the reseller
      excluded (ADR-002); each with its baseline (median of the comparison days) and _lift
  orders_all, revenue_net_all_ghs and the outcome columns  every customer, reseller included:
      cancelled, returned, still pending at export, kept = net - cancelled - returned
  revenue_net_before_corrections_ghs                       the same, before Finance's corrections
  promo_code_orders, promo_code_revenue_net_ghs            lines carrying the promotion's own code
  comparison_days, comparison_dates, comparison_excluded   which days the baseline used, and why the
      others were left out

All promotion windows start and end on the hour (checked on the full history, 2026-12-26), so whole
hours add up to exact windows; the build fails if a window ever does not. Both tables are staged,
checked (gold must reconcile to silver exactly) and go live together.

Usage: work/tools/run_job.sh gold dev
"""
import argparse
import datetime as dt
import time

from pyspark.sql import functions as F, types as T

from pyspark.sql.functions import partitioning as P

from common import AuditFailed, Run, get_spark, namespace, promote, stage

# by month, so the single-month reprocess can replace one month's hours and leave the rest; small
# files (~5,000 rows a month), but the table is read whole only by promo_performance (ADR-004)
def hourly_partitions():                                # a function: a column needs a live session
    return [P.months("activity_date")]



RESELLER_ID = 100001                                    # ADR-002: out of the lift, in the totals
COMPARISON_WEEKS = (-4, -3, -2, -1, 1, 2, 3, 4)         # same weekday and hours, within 4 weeks
CUT_OVER_DAYS = {dt.date(2025, 7, 12), dt.date(2025, 7, 13)}   # storefront change, nearly empty
HISTORY_FIRST, HISTORY_LAST = dt.date(2024, 10, 1), dt.date(2026, 9, 30)
FEW_COMPARISON_DAYS = 4                                 # fewer is flagged (ADR-002)
GHS = "decimal(18,2)"

EVENT_COUNTS = {"views": "view", "cart_adds": "cart_add", "purchases": "purchase",
                "searches": "search", "wishlist_adds": "wishlist"}
ORDER_MEASURES = ["orders", "order_lines", "units", "revenue_gross_ghs", "revenue_net_ghs",
                  "revenue_net_before_corrections_ghs", "revenue_cancelled_ghs",
                  "revenue_returned_ghs", "revenue_pending_ghs"]
LIFT_MEASURES = ["views", "cart_adds", "purchases", "orders", "revenue_net_ghs"]
TOTALS = {"orders": "orders_all", "revenue_net_ghs": "revenue_net_all_ghs",
          "revenue_cancelled_ghs": "revenue_cancelled_ghs", "revenue_returned_ghs": "revenue_returned_ghs",
          "revenue_pending_ghs": "revenue_pending_ghs",
          "revenue_net_before_corrections_ghs": "revenue_net_before_corrections_ghs"}

# a line's net revenue as recorded, before Finance's correction set the discount (ADR-003)
NET_BEFORE_CORRECTIONS = "CAST(quantity * unit_price_ghs - discount_recorded_ghs AS decimal(14,2))"


def describe(spark, text):
    spark.sparkContext.setJobDescription(f"gold: {text}")


# ---- step 1: activity per hour and category -------------------------------------------------

def hourly_activity(spark, silver, run_id, events=None, lines=None):
    """One pass over silver: counts and money per hour, category ('ALL' too) and reseller flag.

    `events`, `lines`: the silver rows to summarise; default all (the single-month reprocess
    passes one month's).

    GROUPING SETS computes the per-category rows and the whole-store rows in the same pass. The
    whole store is not the sum of the categories: searches have no product, and an order with
    lines in two categories is one order, not two. (Copying the event rows per grouping costs
    little: they collapse into a few hour totals inside each task. Measured, 2026-12-26.)
    """
    spark.table(f"{silver}.products").select("product_id", "category").createOrReplaceTempView("g_products")
    (spark.table(f"{silver}.events") if events is None else events).createOrReplaceTempView("g_events")
    (spark.table(f"{silver}.order_lines") if lines is None else lines).createOrReplaceTempView("g_lines")
    by_hour = "GROUP BY GROUPING SETS ((hour_start, reseller, category), (hour_start, reseller))"
    keep = "WHERE whole_store = 1 OR product_category IS NOT NULL"   # rows without a product: store only
    label = "CASE WHEN whole_store = 1 THEN 'ALL' ELSE product_category END AS category"

    counts = ", ".join(f"count_if(event_type = '{t}') AS {name}" for name, t in EVENT_COUNTS.items())
    events = spark.sql(f"""
        SELECT hour_start, reseller, {label}, {', '.join(EVENT_COUNTS)} FROM (
          SELECT hour_start, reseller, category AS product_category, grouping(category) AS whole_store, {counts}
          FROM (SELECT /*+ BROADCAST(p) */ date_trunc('HOUR', e.event_ts) AS hour_start,
                       coalesce(e.customer_id = {RESELLER_ID}, false) AS reseller,
                       p.category, e.event_type
                FROM g_events e LEFT JOIN g_products p ON e.product_id = p.product_id)
          {by_hour}) {keep}""")

    # Orders, in two steps (runtime_report.md, tuning): first one row per order, per category and
    # for the whole store; then count those rows. count(DISTINCT) under GROUPING SETS made Spark
    # copy every line once per grouping and per distinct/non-distinct aggregate, and was the
    # slowest part of gold. Each order has exactly one time (checked: 0 of 2.9 million orders
    # have two), so an order falls in one hour and counting rows is exact. Money is added up as
    # whole pesewas (64-bit integers; sums of decimals past 18 digits use slow arithmetic) and
    # turned back into cedis by exact decimal division only on the small result.
    pesewas = lambda expr: f"CAST(({expr}) * 100 AS BIGINT)"
    by_status = lambda s: f"CASE WHEN status = '{s}' THEN net_p ELSE 0 END"
    cedis = lambda col: f"CAST(CAST(sum({col}) AS DECIMAL(20,0)) / 100 AS {GHS}) AS {col[:-2]}_ghs"
    sums = ["revenue_gross_p", "revenue_net_p", "revenue_net_before_corrections_p",
            "revenue_cancelled_p", "revenue_returned_p", "revenue_pending_p"]
    orders = spark.sql(f"""
        SELECT hour_start, reseller, {label}, count(*) AS orders, sum(n_lines) AS order_lines,
               sum(n_units) AS units, {', '.join(cedis(c) for c in sums)}
        FROM (
          SELECT hour_start, reseller, category AS product_category, grouping(category) AS whole_store,
                 count(*) AS n_lines, sum(quantity) AS n_units,
                 sum(gross_p) AS revenue_gross_p, sum(net_p) AS revenue_net_p,
                 sum(before_p) AS revenue_net_before_corrections_p,
                 sum({by_status('cancelled')}) AS revenue_cancelled_p,
                 sum({by_status('returned')}) AS revenue_returned_p,
                 sum({by_status('pending')}) AS revenue_pending_p
          FROM (SELECT /*+ BROADCAST(p) */ date_trunc('HOUR', o.order_ts) AS hour_start,
                       coalesce(o.customer_id = {RESELLER_ID}, false) AS reseller,
                       p.category, o.order_id, o.quantity, o.status,
                       {pesewas('o.line_gross_ghs')} AS gross_p, {pesewas('o.line_net_ghs')} AS net_p,
                       {pesewas(NET_BEFORE_CORRECTIONS)} AS before_p
                FROM g_lines o LEFT JOIN g_products p ON o.product_id = p.product_id)
          GROUP BY GROUPING SETS ((hour_start, reseller, category, order_id), (hour_start, reseller, order_id)))
        {keep}
        GROUP BY hour_start, reseller, product_category, whole_store""")

    measures = list(EVENT_COUNTS) + ORDER_MEASURES
    zero_if_none = lambda m: F.coalesce(F.col(m), F.lit(0)).cast(GHS if m.endswith("_ghs") else "long").alias(m)
    return (events.join(orders, ["hour_start", "reseller", "category"], "full")
            .select(F.to_date("hour_start").alias("activity_date"), "hour_start", "category", "reseller",
                    *[zero_if_none(m) for m in measures], F.lit(run_id).alias("_run_id")))


# ---- step 2: promotion windows against comparable ordinary days -----------------------------

CALENDAR_SCHEMA = T.StructType([
    T.StructField("promo_code", T.StringType()), T.StructField("offset_weeks", T.IntegerType()),
    T.StructField("window_start", T.TimestampNTZType()), T.StructField("window_end", T.TimestampNTZType()),
    T.StructField("excluded", T.StringType())])


def days_of(start, end):
    """The calendar days a window [start, end) touches."""
    day, last = start.date(), (end - dt.timedelta(microseconds=1)).date()
    days = []
    while day <= last:
        days.append(day)
        day += dt.timedelta(days=1)
    return days


def promotion_calendar(promos):
    """Each promotion's own window (offset 0) and its candidate comparison windows: the same
    weekday and clock hours 1 to 4 weeks before and after, each with the reason it is excluded.

    74 promotions x 9 windows: reference data, small enough to reason about in plain Python on the
    driver. Nothing here touches the events or order lines.
    """
    promo_days = {d for p in promos for d in days_of(p["starts_at"], p["ends_at"])}
    rows = []
    for p in promos:
        for k in (0,) + COMPARISON_WEEKS:
            start, end = p["starts_at"] + dt.timedelta(weeks=k), p["ends_at"] + dt.timedelta(weeks=k)
            days, excluded = days_of(start, end), None
            if k and promo_days.intersection(days):
                excluded = "a promotion runs that day"
            elif k and CUT_OVER_DAYS.intersection(days):
                excluded = "storefront cut-over day"
            elif k and (days[0] < HISTORY_FIRST or days[-1] > HISTORY_LAST):
                excluded = "outside the history"
            rows.append((p["promo_code"], k, start, end, excluded))
    return rows


def promo_performance(spark, silver, hourly, run_id):
    promotions = spark.table(f"{silver}.promotions")
    promos = [r.asDict() for r in promotions.select(
        "promo_code", F.col("starts_at").cast("timestamp_ntz").alias("starts_at"),
        F.col("ends_at").cast("timestamp_ntz").alias("ends_at")).collect()]
    off_hour = [p["promo_code"] for p in promos
                if any(t.minute or t.second or t.microsecond for t in (p["starts_at"], p["ends_at"]))]
    if off_hour:
        raise AuditFailed(f"promotion windows not on the hour, hourly_activity cannot add up to them: {off_hour}")

    calendar = (spark.createDataFrame(promotion_calendar(promos), CALENDAR_SCHEMA)
                .withColumn("window_start", F.col("window_start").cast("timestamp"))   # Ghana = UTC
                .withColumn("window_end", F.col("window_end").cast("timestamp")))

    info = promotions.select("promo_code", "promo_name", F.col("category").alias("promo_category"),
                             "discount_pct", "starts_at", "ends_at")
    slices = (info.withColumn("slice", F.lit("whole store")).withColumn("slice_category", F.lit("ALL"))
              .unionByName(info.where("promo_category <> 'ALL'")
                           .withColumn("slice", F.lit("promotion category"))
                           .withColumn("slice_category", F.col("promo_category"))))

    # every used window, as its hours, joined to the hourly rows of its slice
    hour = F.expr("INTERVAL 1 HOUR")
    hours = (calendar.where("excluded IS NULL")
             .join(slices.select("promo_code", "slice", "slice_category"), "promo_code")
             .withColumn("hour_start", F.explode(F.sequence("window_start", F.col("window_end") - hour, hour))))
    activity = hourly.select("hour_start", F.col("category").alias("slice_category"), "reseller",
                             *LIFT_MEASURES, *[m for m in TOTALS if m not in LIFT_MEASURES])
    joined = hours.join(activity, ["hour_start", "slice_category"], "left")

    shoppers = lambda m: F.coalesce(F.sum(F.when(~F.col("reseller"), F.col(m))), F.lit(0))
    everyone = lambda m: F.coalesce(F.sum(m), F.lit(0))
    per_window = joined.groupBy("promo_code", "slice", "offset_weeks", "window_start").agg(
        *[shoppers(m).alias(m) for m in LIFT_MEASURES],
        *[everyone(m).alias(name) for m, name in TOTALS.items()])

    window = per_window.where("offset_weeks = 0").drop("offset_weeks", "window_start")
    baseline = (per_window.where("offset_weeks <> 0").groupBy("promo_code", "slice").agg(
        F.count("*").alias("comparison_days"),
        F.sort_array(F.collect_list(F.to_date("window_start"))).alias("comparison_dates"),
        *[F.median(F.col(m).cast("double")).alias(f"{m}_baseline") for m in LIFT_MEASURES]))
    excluded = (calendar.where("excluded IS NOT NULL").groupBy("promo_code").agg(
        F.sort_array(F.collect_list(F.concat_ws(": ", F.to_date("window_start").cast("string"), "excluded")))
        .alias("comparison_excluded")))

    lines = spark.table(f"{silver}.order_lines")
    code_lines = (lines.join(info.select("promo_code", "starts_at", "ends_at"), "promo_code")
                  .where((F.col("order_ts") >= F.col("starts_at")) & (F.col("order_ts") < F.col("ends_at")))
                  .groupBy("promo_code").agg(F.countDistinct("order_id").alias("promo_code_orders"),
                                             F.sum("line_net_ghs").cast(GHS).alias("promo_code_revenue_net_ghs")))

    def baseline_col(m):
        name = m.replace("_ghs", "_baseline_ghs") if m.endswith("_ghs") else f"{m}_baseline"
        return F.col(f"{m}_baseline").cast(GHS if m.endswith("_ghs") else "double").alias(name)

    def lift_col(m):
        base = F.col(f"{m}_baseline")
        return F.when(base > 0, F.round(F.col(m).cast("double") / base - 1, 4)).alias(
            m.replace("_ghs", "_lift") if m.endswith("_ghs") else f"{m}_lift")

    result = (slices.join(window, ["promo_code", "slice"])
              .join(baseline, ["promo_code", "slice"], "left")
              .join(excluded, "promo_code", "left")
              .join(code_lines, "promo_code", "left"))
    lift_cols = [c for m in LIFT_MEASURES for c in (F.col(m), baseline_col(m), lift_col(m))]
    return result.select(
        "promo_code", "promo_name", "promo_category", "discount_pct", "slice", "slice_category",
        "starts_at", "ends_at", *lift_cols,
        "orders_all", "revenue_net_all_ghs", "revenue_cancelled_ghs", "revenue_returned_ghs",
        "revenue_pending_ghs",
        (F.col("revenue_net_all_ghs") - F.col("revenue_cancelled_ghs") - F.col("revenue_returned_ghs"))
        .cast(GHS).alias("revenue_kept_ghs"),
        "revenue_net_before_corrections_ghs",
        F.coalesce("promo_code_orders", F.lit(0)).alias("promo_code_orders"),
        F.coalesce("promo_code_revenue_net_ghs", F.lit(0).cast(GHS)).alias("promo_code_revenue_net_ghs"),
        F.coalesce("comparison_days", F.lit(0)).alias("comparison_days"),
        (F.coalesce("comparison_days", F.lit(0)) < FEW_COMPARISON_DAYS).alias("few_comparison_days"),
        "comparison_dates", "comparison_excluded", F.lit(run_id).alias("_run_id"))


# ---- checks on the staged versions -----------------------------------------------------------

def check_gold(spark, silver, staged, stats, month=None):
    """Return the failed checks; gold must reconcile to silver exactly.

    `month` (start, end) dates: reconcile only that month's hours with that month of silver
    (the single-month reprocess); an order falls in one hour, so the month's sums must match."""
    failures = []
    describe(spark, "check - hourly activity reconciles to silver")
    between = lambda col: (F.lit(True) if month is None
                           else (F.col(col) >= F.lit(month[0])) & (F.col(col) < F.lit(month[1])))
    store = staged["hourly_activity"].where("category = 'ALL'").where(between("activity_date"))
    got = store.agg(*[F.sum(c).alias(c) for c in EVENT_COUNTS],
                    F.sum("orders").alias("orders"), F.sum("revenue_net_ghs").alias("revenue_net_ghs"),
                    F.sum("revenue_net_before_corrections_ghs").alias("before")).first()
    ev = spark.table(f"{silver}.events").where(between("event_date")).agg(
        *[F.count_if(F.col("event_type") == t).alias(n) for n, t in EVENT_COUNTS.items()]).first()
    ol = spark.table(f"{silver}.order_lines").where(between("order_date")).agg(
        F.countDistinct("order_id").alias("orders"), F.sum("line_net_ghs").alias("revenue_net_ghs"),
        F.sum(F.expr(NET_BEFORE_CORRECTIONS)).alias("before")).first()
    expected = {**{n: ev[n] for n in EVENT_COUNTS}, "orders": ol["orders"],
                "revenue_net_ghs": ol["revenue_net_ghs"], "before": ol["before"]}
    for name, want in expected.items():
        stats[f"silver.{name}"] = int(want)
        if got[name] != want:
            failures.append(f"hourly_activity: whole-store {name} {got[name]:,} but silver has {want:,}")
    stats["hourly_activity.rows"] = staged["hourly_activity"].count()

    describe(spark, "check - promotion performance")
    promos = spark.table(f"{silver}.promotions")
    want_rows = promos.count() + promos.where("category <> 'ALL'").count()
    r = staged["promo_performance"].agg(
        F.count("*").alias("rows"),
        F.sum((F.col("views") == 0).cast("int")).alias("zero_views"),
        F.sum(F.col("few_comparison_days").cast("int")).alias("few_days"),
        F.sum(((F.col("slice") == "whole store") & (F.col("revenue_net_lift") > 0)).cast("int")).alias("revenue_up"),
    ).first()
    stats.update({"promo_performance.rows": r["rows"], "promo_performance.few_comparison_days": r["few_days"],
                  "promo_performance.revenue_lift_positive": r["revenue_up"] or 0})
    if r["rows"] != want_rows:
        failures.append(f"promo_performance: {r['rows']} rows, expected {want_rows} (one per promotion and slice)")
    if r["zero_views"]:
        failures.append(f"promo_performance: {r['zero_views']} windows with zero views; the old report's "
                        f"vocabulary bug (F-04) or a broken join")
    return failures


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--env", required=True)
    ap.add_argument("--data", help="unused: gold reads silver, not the raw files")
    ap.add_argument("--code-version", required=True)
    ap.add_argument("--scope", default="full", choices=["full"])
    args = ap.parse_args()

    spark = get_spark(f"gold-{args.env}")
    silver, gold = namespace(args.env, "silver"), namespace(args.env, "gold")
    run = Run(spark, args.env, "gold", args.scope, args.code_version)
    stats = run.metrics
    run.start()
    print(f"run {run.id}  env={args.env}  {silver} -> {gold}  code={args.code_version}")
    t_run = time.time()
    try:
        reason = f"gold {args.scope} build"
        staged = {}
        t = time.time()
        describe(spark, "stage hourly_activity (the one pass over silver)")
        staged["hourly_activity"] = stage(hourly_activity(spark, silver, run.id),
                                          f"{gold}.hourly_activity", run, reason, hourly_partitions())
        stats["hourly_activity.stage_seconds"] = round(time.time() - t)
        print(f"1 staged {gold}.hourly_activity ({time.time() - t:.1f}s)")

        t = time.time()
        describe(spark, "stage promo_performance")
        staged["promo_performance"] = stage(promo_performance(spark, silver, staged["hourly_activity"], run.id),
                                            f"{gold}.promo_performance", run, reason)
        stats["promo_performance.stage_seconds"] = round(time.time() - t)
        print(f"2 staged {gold}.promo_performance ({time.time() - t:.1f}s)")

        t = time.time()
        failures = check_gold(spark, silver, staged, stats)
        print(f"3 checks on the staged versions ({time.time() - t:.1f}s)")
        print("  reconciliation silver -> gold (whole store, all hours summed)")
        for n in list(EVENT_COUNTS) + ["orders", "revenue_net_ghs", "before"]:
            print(f"    {n:18} silver {stats[f'silver.{n}']:>15,}")
        print(f"  hourly_activity rows {stats['hourly_activity.rows']:,}; promo_performance rows "
              f"{stats['promo_performance.rows']}; whole-store revenue lift above zero in "
              f"{stats['promo_performance.revenue_lift_positive']}; fewer than {FEW_COMPARISON_DAYS} "
              f"comparison days in {stats['promo_performance.few_comparison_days']}")
        if failures:
            raise AuditFailed(f"{len(failures)} check(s) failed; nothing went live, the branches "
                              f"audit_{run.id} are kept for inspection:\n  " + "\n  ".join(failures))
        for name in staged:
            promote(spark, f"{gold}.{name}", run)
        print("4 all checks passed; both tables went live together")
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
