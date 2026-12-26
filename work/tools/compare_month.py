"""Read-only: did the last reprocess of a month change anything it should not have?

For each table the single-month reprocess writes, compare the live version with the version just
before it (Iceberg keeps both: time travel):
  - inside the month: rows in one and not the other, both ways, ignoring _run_id. When the raw
    files have not changed, a reprocessed month must equal the month it replaced row for row.
  - outside the month: row counts, which must be equal (the files are not even rewritten).
Usage: spark-submit /home/jovyan/work/tools/compare_month.py --env full --month 2026-04
"""
import argparse
import datetime as dt
import sys

sys.path.insert(0, "/home/jovyan/work/jobs")
from common import get_spark, namespace  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--env", required=True)
ap.add_argument("--month", required=True)
args = ap.parse_args()

start = dt.date.fromisoformat(f"{args.month}-01")
end = (start + dt.timedelta(days=32)).replace(day=1)
ns = lambda layer: namespace(args.env, layer)
TABLES = [(f"{ns('bronze')}.clickstream_legacy", "_arrival_date"),
          (f"{ns('bronze')}.clickstream_platform", "_arrival_date"),
          (f"{ns('bronze')}.order_lines", "_export_date"),
          (f"{ns('silver')}.events", "event_date"),
          (f"{ns('silver')}.order_lines", "order_date"),
          (f"{ns('gold')}.hourly_activity", "activity_date"),
          (f"{ns('gold')}.promo_performance", None)]

spark = get_spark("compare-month")
ok = True
for table, col in TABLES:
    now, before = spark.sql(f"""SELECT s.snapshot_id, s.parent_id FROM {table}.snapshots s
                                JOIN {table}.refs r ON s.snapshot_id = r.snapshot_id
                                WHERE r.name = 'main'""").first()
    note = spark.sql(f"SELECT summary FROM {table}.snapshots WHERE snapshot_id = {now}").first()["summary"]
    if note.get("scope", "") != f"month {args.month}":
        print(f"{table:40} live version is not from a reprocess of {args.month} "
              f"(scope {note.get('scope')!r}): skipped")
        continue
    new = spark.sql(f"SELECT * FROM {table} VERSION AS OF {now}")
    old = spark.sql(f"SELECT * FROM {table} VERSION AS OF {before}")
    cols = [c for c in new.columns if c != "_run_id"]
    inside = f"{col} >= DATE'{start}' AND {col} < DATE'{end}'" if col else "true"
    n_new, n_old = new.where(inside).select(cols), old.where(inside).select(cols)
    added, removed = n_new.exceptAll(n_old).count(), n_old.exceptAll(n_new).count()
    rows = n_new.count()
    outside = (new.where(f"NOT ({inside})").count(), old.where(f"NOT ({inside})").count()) if col else (0, 0)
    same = added == 0 and removed == 0 and outside[0] == outside[1]
    ok &= same
    print(f"{table:40} {'SAME' if same else 'DIFFERENT':9} month rows {rows:>11,}  "
          f"new-only {added:,}  old-only {removed:,}  other months {outside[0]:,} vs {outside[1]:,}  "
          f"changed partitions {note.get('changed-partition-count')}")
spark.stop()
sys.exit(0 if ok else 1)
