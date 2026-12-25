"""Where does the CPU go? Time each piece of the bronze/silver per-row work on one month.

The full runs are CPU-bound (runtime_report.md, tuning round 1): wall time = total task time
divided by 4 cores, so only less work per row makes them faster. This script times the work
piece by piece on one month of raw platform events, adding one piece per step. Each step
ends in the "noop" sink, which runs the whole plan but writes nothing, except the steps that
measure the Parquet write itself (into a throwaway Iceberg table, dropped at the end).

Usage (Spark container):
  spark-submit /home/jovyan/work/tools/cost_breakdown.py [data_root] [month]
  defaults: /home/jovyan/data/history 2026-03
"""
import glob
import os
import sys
import time

from pyspark.sql import functions as F

sys.path.insert(0, "/home/jovyan/work/jobs")
from common import MONEY, PLATFORM_EVENTS, get_spark  # noqa: E402

root = sys.argv[1] if len(sys.argv) > 1 else "/home/jovyan/data/history"
month = sys.argv[2] if len(sys.argv) > 2 else "2026-03"
folders = sorted(glob.glob(f"{root}/clickstream/ingest_date={month}-*"))
n_files = sum(len(glob.glob(f"{d}/*.parquet")) for d in folders)

spark = get_spark("cost-breakdown")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.zz_bench")


def raw():
    return (spark.read.schema(PLATFORM_EVENTS).option("recursiveFileLookup", "true")
            .option("pathGlobFilter", "*.parquet").parquet(*folders))


def noop(df):
    df.write.format("noop").mode("overwrite").save()


def iceberg(df, codec):
    (df.writeTo("lake.zz_bench.t").partitionedBy(F.months("_arrival_date"))
       .tableProperty("write.parquet.compression-codec", codec).createOrReplace())
    mb = spark.sql("SELECT sum(file_size_in_bytes)/1e6 FROM lake.zz_bench.t.files").first()[0]
    return f"{codec}: {mb:,.1f} MB written"


path = F.col("_metadata.file_path")
regex_lineage = lambda df: (df  # what bronze does today: two regular expressions per row
    .withColumn("_source_file", F.regexp_replace(path, rf"^.*?{root}/", ""))
    .withColumn("_arrival_date", F.to_date(F.regexp_extract("_source_file", r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)))
    .withColumn("_run_id", F.lit("bench")))
plain_lineage = lambda df: (df  # the same values with plain string functions, no regex
    .withColumn("_source_file", F.substring_index(path, f"{os.path.basename(root)}/", -1))
    .withColumn("_arrival_date", F.to_date(F.substring(F.substring_index(path, "ingest_date=", -1), 1, 10)))
    .withColumn("_run_id", F.lit("bench")))
vocab = F.create_map(*[F.lit(x) for x in ("view", "view", "add_to_cart", "cart_add", "purchase",
                                           "purchase", "search", "search", "wishlist", "wishlist")])
silver_shape = lambda df, decimal_price: df.select(  # silver's per-row work on the same rows
    "event_id", "session_id",
    F.when(F.col("customer_id") == 0, F.lit(None).cast("long")).otherwise(F.col("customer_id")).alias("customer_id"),
    "product_id", F.try_element_at(vocab, F.col("event_type")).alias("event_type"),
    "event_ts", F.to_date("event_ts").alias("event_date"),
    ((F.col("price_pesewas").cast("decimal(16,0)") / 100).cast(MONEY) if decimal_price
     else F.col("price_pesewas")).alias("price"),
    "device", "city", "referrer", "order_id", "app_version", "_source_file", "_arrival_date")

steps = [
    ("warm-up: read all columns (not counted)", lambda: noop(raw())),
    ("1 read all columns", lambda: noop(raw())),
    ("2 read + lineage with regex (bronze today)", lambda: noop(regex_lineage(raw()))),
    ("3 read + lineage with plain string functions", lambda: noop(plain_lineage(raw()))),
    ("4 = 3 + write Parquet, zstd (Iceberg default)", lambda: iceberg(plain_lineage(raw()), "zstd")),
    ("5 = 3 + write Parquet, snappy", lambda: iceberg(plain_lineage(raw()), "snappy")),
    ("6 = 3 + silver's row work, price as decimal", lambda: noop(silver_shape(plain_lineage(raw()), True))),
    ("7 = 3 + silver's row work, price kept as integer", lambda: noop(silver_shape(plain_lineage(raw()), False))),
]

rows = raw().count()
print(f"\nmonth {month}: {len(folders)} folders, {n_files:,} files, {rows:,} rows")
differ = (regex_lineage(raw()).select("_source_file", "_arrival_date")
          .exceptAll(plain_lineage(raw()).select("_source_file", "_arrival_date")).count())
print(f"regex and plain lineage give identical values: {differ == 0} ({differ} rows differ)\n")
for name, run in steps:
    spark.sparkContext.setJobDescription(name)
    t = time.time()
    note = run() or ""
    secs = time.time() - t
    print(f"{name:52} {secs:7.1f}s  {secs / rows * 1e6:5.1f} us/row  {note}")
spark.sql("DROP TABLE lake.zz_bench.t PURGE")
spark.sql("DROP NAMESPACE lake.zz_bench")
spark.stop()
