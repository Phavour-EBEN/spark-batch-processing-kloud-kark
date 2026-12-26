"""Migration 002: gold.hourly_activity, unpartitioned -> partitioned by month of activity_date.

Why: the single-month reprocess replaces one month of hours and must leave the other months'
files untouched; Iceberg can only do that cleanly when the month is a partition (ADR-004).

How, without rebuilding: Iceberg's partition evolution. ADD PARTITION FIELD changes the table's
layout for future writes only (metadata); the existing file, written under the old layout, would
still hold every month, so it is rewritten into the new layout with rewrite_data_files. Same
rows, same snapshot history before it; the rewrite is one more snapshot ("replace", no data
change), and earlier versions can still be read (time travel).

Safe to run more than once: each step is skipped when already done.
Usage: spark-submit /home/jovyan/work/tools/migrate_002_hourly_by_month.py --env dev
"""
import argparse
import sys

sys.path.insert(0, "/home/jovyan/work/jobs")
from common import get_spark, namespace  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--env", required=True)
args = ap.parse_args()

spark = get_spark("migrate-002")
table = f"{namespace(args.env, 'gold')}.hourly_activity"
if not spark.catalog.tableExists(table):
    print(f"{table} does not exist yet: nothing to migrate, the next gold build creates it by month")
else:
    rows_before = spark.table(table).count()
    if "partition" in spark.table(f"{table}.partitions").columns:
        print(f"{table}: already partitioned by month")
    else:
        spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD months(activity_date)")
        print(f"{table}: partition field months(activity_date) added")
    # files written before the change have no month in their partition value
    old = spark.sql(f"SELECT count(*) n FROM {table}.files "
                    f"WHERE partition.activity_date_month IS NULL").first()["n"]
    if old:
        ident = table.split(".", 1)[1]
        r = spark.sql(f"CALL lake.system.rewrite_data_files(table => '{ident}', "
                      f"options => map('rewrite-all', 'true'))").first()
        print(f"{table}: rewrote {r['rewritten_data_files_count']} file(s) into "
              f"{r['added_data_files_count']}, one or more per month")
    rows_after = spark.table(table).count()
    print(f"{table}: rows before {rows_before:,}, after {rows_after:,}")
    if rows_after != rows_before:
        raise SystemExit("row count changed: investigate before using the table")
    spark.sql(f"SELECT spec_id, count(*) AS files, sum(record_count) AS rows FROM {table}.files "
              f"GROUP BY spec_id").show()
spark.stop()
