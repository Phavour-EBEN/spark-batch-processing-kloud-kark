"""Migration 001: silver.events price_ghs (decimal cedis) -> price_pesewas (whole pesewas, bigint).

Why: the cost breakdown showed decimal division was a large per-row cost in silver; integer
pesewas are exact and cheap (ADR-002, dated note). Iceberg cannot change decimal to bigint in
place, so the column is added and the old one dropped. This changes the table's schema only:
earlier snapshots keep their own schema and can still be read (time travel), no data is
rewritten, and the next silver build fills the new column.

Safe to run more than once: it does nothing when the table already has the new column.
Usage: spark-submit /home/jovyan/work/tools/migrate_001_event_price.py --env dev
"""
import argparse
import sys

sys.path.insert(0, "/home/jovyan/work/jobs")
from common import get_spark, namespace  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--env", required=True)
args = ap.parse_args()

spark = get_spark("migrate-001")
table = f"{namespace(args.env, 'silver')}.events"
if not spark.catalog.tableExists(table):
    print(f"{table} does not exist yet: nothing to migrate, the next build creates it")
else:
    cols = spark.table(table).columns
    if "price_pesewas" not in cols:
        spark.sql(f"ALTER TABLE {table} ADD COLUMN price_pesewas BIGINT AFTER price_ghs")
        print(f"{table}: added price_pesewas")
    if "price_ghs" in cols:
        spark.sql(f"ALTER TABLE {table} DROP COLUMN price_ghs")
        print(f"{table}: dropped price_ghs")
    print(f"{table} columns now: {spark.table(table).columns}")
spark.stop()
