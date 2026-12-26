"""Bronze: every raw row as delivered, typed with an explicit schema, tagged with its origin.

ADR-001 (layers) and ADR-003 (traceability). Nothing is cleaned or removed here: bronze must
equal the raw exports row for row, file for file.

Steps
  1. check: read every Parquet footer (metadata only) and every CSV header; each file must
     match exactly one known schema of its source. Anything unknown stops the run before a
     single row is read (F-07: a wrong type is invisible to a count, so check up front).
     The footers also give each file's row count: the raw side of the reconciliation.
  2. read each source and schema version with its explicit schema; add lineage columns
     (_source_file, _arrival_date or _export_date, _run_id).
  3. write-audit-publish each table: per-file row counts on the staged version must equal the
     footer counts, and no lineage date may be empty; only then does the table go live.
  4. record the run (started / succeeded / failed) in the run log.

Usage (inside the Spark container; work/tools/run_job.sh does this for you):
  spark-submit /home/jovyan/work/jobs/bronze.py --env dev --data /home/jovyan/data/dev \
               --code-version <git-commit>
This job loads everything; reprocess_month.py reuses its steps for one month's folders.
"""
import argparse
import csv
import glob
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from functools import reduce

import pyarrow.parquet as pq
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.functions import partitioning as P

from common import (AuditFailed, CORRECTIONS, LEGACY_EVENTS, NO_SHUFFLE_WRITE, ORDERS_V1, ORDERS_V2,
                    PLATFORM_EVENTS, PRODUCTS, PROMOTIONS, Run, arrow_signature, get_spark,
                    namespace, publish)

# How Spark packs raw files into tasks (runtime_report.md, tuning: runs 6 and 7). Each file is
# counted as at least openCostInBytes; the default 4 MB turns thousands of small raw files into
# ~290 tiny tasks, and without a shuffle each task writes its own file. Spark also caps a task at
# (scan size / minPartitionNum), which defaults to the 4 cores.
# - platform (9,199 small files): a month fills tasks of up to 256 MB (minPartitionNum 1):
#   49 files of 34 MB instead of 203 of 8 MB, and a little faster.
# - legacy (30 large files): one task per month made 11 heavy tasks, 139 s -> 249 s; it keeps
#   ~4 tasks per month.
FILE_PACKING = {"spark.sql.files.openCostInBytes": "1m", "spark.sql.files.maxPartitionBytes": "64m"}
PACKING_BY_TABLE = {"clickstream_platform": {"spark.sql.files.maxPartitionBytes": "256m",
                                             "spark.sql.files.minPartitionNum": "1"}}
PACKING_KEYS = {k for conf in [FILE_PACKING, *PACKING_BY_TABLE.values()] for k in conf}


def use_packing(spark, table=None):
    """Set the packing for reading `table`'s raw files; table=None restores Spark's defaults.
    Read when the write runs, so it can differ from one table to the next."""
    conf = {**FILE_PACKING, **PACKING_BY_TABLE.get(table, {})} if table else {}
    for key in PACKING_KEYS:
        if key in conf:
            spark.conf.set(key, conf[key])
        else:
            spark.conf.unset(key)
# the shuffle-free write only where each task holds one month: the two clickstream tables
NO_SHUFFLE_TABLES = {"clickstream_legacy", "clickstream_platform"}

# source -> (file pattern under the data root, {schema version: Spark schema})
PARQUET_SOURCES = {
    "clickstream_legacy":   ("clickstream/year=*/month=*/*.parquet", {1: LEGACY_EVENTS}),
    "clickstream_platform": ("clickstream/ingest_date=*/*.parquet", {1: PLATFORM_EVENTS}),
    "order_lines":          ("orders/export_date=*/*.parquet", {1: ORDERS_V1, 2: ORDERS_V2}),
    "products":             ("reference/products.parquet", {1: PRODUCTS}),
}
# sources stored by month, which the single-month reprocess reloads; the others are whole-history
# reference files and change only with a full rebuild
MONTHLY_SOURCES = {"clickstream_legacy", "clickstream_platform", "order_lines"}
CSV_SOURCES = {
    "promotions":  ("reference/promotions.csv", PROMOTIONS, {"timestampNTZFormat": "yyyy-MM-dd HH:mm"}),
    "corrections": ("corrections/finance_corrections.csv", CORRECTIONS, {"dateFormat": "yyyy-MM-dd"}),
}


# ---- step 1: check every file before reading anything ------------------------------------

def check_files(root, month=None):
    """Return {source: {version: {relative_path: rows}}}; raise if any file is unknown.

    With `month` ("2026-03"): only the monthly sources, only their folders of that month (the
    single-month reprocess). A monthly source with no folder that month is left out.
    """
    sources = {s: v for s, v in PARQUET_SOURCES.items() if month is None or s in MONTHLY_SOURCES}
    known = {src: {arrow_signature(s): v for v, s in versions.items()}
             for src, (_, versions) in sources.items()}
    work = [(src, p) for src, (pattern, _) in sources.items()
            for p in sorted(glob.glob(f"{root}/{pattern}"))
            if month is None or folder_month(os.path.dirname(p)) == month]

    def footer(item):
        src, path = item
        try:
            meta = pq.read_metadata(path)
            sig = tuple((f.name, str(f.type)) for f in meta.schema.to_arrow_schema())
            return src, path, sig, meta.num_rows, None
        except Exception as e:                       # unreadable file: report, don't crash
            return src, path, None, 0, f"unreadable: {e}"

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(footer, work))

    inventory = {src: {} for src in sources}
    problems = []
    for src, path, sig, rows, err in results:
        rel = os.path.relpath(path, root)
        version = known[src].get(sig) if sig else None
        if version is None:
            problems.append(f"{rel}: {err or 'schema matches no known version of ' + src}"
                            + ("" if err else f"\n      found: {sig}"))
            continue
        inventory[src].setdefault(version, {})[rel] = rows
    if month is not None:
        inventory = {src: v for src, v in inventory.items() if v}
        if not inventory and not problems:
            problems.append(f"no raw folder of month {month} in any monthly source")
    for src, (pattern, _) in sources.items():
        if month is None and not inventory[src]:
            problems.append(f"{src}: no files match {pattern}")

    for src, (rel, schema, _) in CSV_SOURCES.items():
        if month is not None:
            break                                    # reference files: full rebuild only
        path = f"{root}/{rel}"
        if not os.path.exists(path):
            problems.append(f"{rel}: missing")
            continue
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            header = next(reader, [])
            rows = sum(1 for _ in reader)
        if header != schema.fieldNames():
            problems.append(f"{rel}: header {header} is not {schema.fieldNames()}")
        inventory[src] = {1: {rel: rows}}

    if problems:
        raise AuditFailed(f"{len(problems)} file(s) failed the schema check; nothing was read:\n  "
                          + "\n  ".join(problems[:20]))
    return inventory


# ---- step 2: read with explicit schemas, add lineage --------------------------------------

# the month a raw folder belongs to: ingest_date=2026-03-14, export_date=..., year=2025/month=03
FOLDER_MONTH = re.compile(r"(?:ingest_date|export_date)=(\d{4}-\d{2})|year=(\d{4})/month=(\d{2})")


def folder_month(folder):
    m = FOLDER_MONTH.search(folder)
    return (m.group(1) or f"{m.group(2)}-{m.group(3)}") if m else ""


def read_parquet(spark, root, schema, rel_paths):
    """One scan per month of folders, joined with union: every task then reads files of a single
    month, so the table can be written without Iceberg's shuffle by month (NO_SHUFFLE_WRITE).
    One scan of all folders would pack files of different months into the same task.

    Folders, not the 9,000+ files, are passed: Spark checks every path it is given in its own
    small task. The audit still guarantees that exactly the checked files were read.
    """
    by_month = {}
    for folder in sorted({os.path.dirname(f"{root}/{p}") for p in rel_paths}):
        by_month.setdefault(folder_month(folder), []).append(folder)
    # path relative to the data root, added inside each scan: the hidden _metadata column belongs
    # to a file scan and does not pass through a union. Plain string functions, not a regex: same
    # values, less CPU per row (runtime_report.md, cost breakdown)
    source_file = F.expr(f"substr(_metadata.file_path, instr(_metadata.file_path, '{root}/') + {len(root) + 1})")
    scans = [spark.read.schema(schema)
             .option("recursiveFileLookup", "true")      # no partition columns guessed from folder names
             .option("pathGlobFilter", "*.parquet")
             .parquet(*folders)
             .withColumn("_source_file", source_file)
             for _, folders in sorted(by_month.items())]
    return reduce(DataFrame.unionByName, scans)


def path_value(key, length):
    """The `length` characters after `key` in _source_file, e.g. path_value('ingest_date=', 10)."""
    return F.substring(F.substring_index("_source_file", key, -1), 1, length)


def date_from_path(key):
    return F.to_date(path_value(key, 10))


def build_tables(spark, root, inventory, run_id):
    """Return {table: (DataFrame, partition spec, lineage date column or None)}."""
    """Only the sources in `inventory` (all of them, or a month's monthly sources)."""
    files = lambda src, v: inventory[src][v]
    tables = {}

    if "clickstream_legacy" in inventory:
        legacy = read_parquet(spark, root, LEGACY_EVENTS, files("clickstream_legacy", 1))
        legacy = legacy.withColumn("_arrival_date", F.make_date(
            path_value("year=", 4).cast("int"), path_value("month=", 2).cast("int"), F.lit(1)))
        tables["clickstream_legacy"] = (legacy, [P.months("_arrival_date")], "_arrival_date")

    if "clickstream_platform" in inventory:
        platform = read_parquet(spark, root, PLATFORM_EVENTS, files("clickstream_platform", 1))
        platform = platform.withColumn("_arrival_date", date_from_path("ingest_date="))
        tables["clickstream_platform"] = (platform, [P.months("_arrival_date")], "_arrival_date")

    # one order table: v1's numeric customer_id becomes text, which loses nothing; turning
    # "C0001234" into a number is a cleaning decision and belongs to silver (F-07)
    parts = []
    for version, schema in ((1, ORDERS_V1), (2, ORDERS_V2)):
        if version in inventory.get("order_lines", {}):
            df = read_parquet(spark, root, schema, files("order_lines", version))
            parts.append(df.withColumn("customer_id", F.col("customer_id").cast("string"))
                           .withColumn("_schema_version", F.lit(version)))
    if parts:
        orders = reduce(DataFrame.unionByName, parts)
        orders = orders.withColumn("_export_date", date_from_path("export_date="))
        tables["order_lines"] = (orders, [P.months("_export_date")], "_export_date")

    if "products" in inventory:
        tables["products"] = (read_parquet(spark, root, PRODUCTS, files("products", 1)), [], None)

    for src, (rel, schema, fmt) in CSV_SOURCES.items():
        if src not in inventory:
            continue
        df = (spark.read.schema(schema).option("header", True).option("enforceSchema", False)
              .option("mode", "FAILFAST").options(**fmt).csv(f"{root}/{rel}")
              .withColumn("_source_file", F.lit(rel)))
        tables[src] = (df, [], None)

    return {name: (df.withColumn("_run_id", F.lit(run_id)), spec, date_col)
            for name, (df, spec, date_col) in tables.items()}


# ---- step 3: the audit run on each staged table -------------------------------------------

def counts_match(expected, date_col):
    """Audit: rows per source file on the staged table == rows in the raw file's footer."""
    def audit(staged):
        aggs = [F.count("*").alias("rows")]
        if date_col:
            aggs.append(F.sum(F.col(date_col).isNull().cast("int")).alias("no_date"))
        got = {r["_source_file"]: r for r in staged.groupBy("_source_file").agg(*aggs).collect()}
        wrong = [f"{f}: raw {n:,}, bronze {got[f]['rows'] if f in got else 0:,}"
                 for f, n in expected.items() if (got[f]["rows"] if f in got else 0) != n]
        wrong += [f"{f}: in bronze but not among the checked files" for f in got if f not in expected]
        if date_col:
            wrong += [f"{f}: {r['no_date']:,} rows without {date_col}" for f, r in got.items() if r["no_date"]]
        if wrong:
            raise AuditFailed(f"{len(wrong)} problem(s):\n  " + "\n  ".join(wrong[:20]))
        return sum(r["rows"] for r in got.values())
    return audit


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--env", required=True, help="dev | full | another copy's name")
    ap.add_argument("--data", required=True, help="root folder of the raw exports")
    ap.add_argument("--code-version", required=True, help="git commit of this code")
    ap.add_argument("--scope", default="full", choices=["full"])
    args = ap.parse_args()
    root = args.data.rstrip("/")

    spark = get_spark(f"bronze-{args.env}")
    run = Run(spark, args.env, "bronze", args.scope, args.code_version)
    run.start()
    print(f"run {run.id}  env={args.env}  data={root}  code={args.code_version}")
    t_run = time.time()
    try:
        t = time.time()
        inventory = check_files(root)
        run.metrics["check.seconds"] = round(time.time() - t)
        n_files = sum(len(fs) for vs in inventory.values() for fs in vs.values())
        print(f"1 schema check: {n_files:,} files, all match a known schema "
              f"({time.time() - t:.1f}s)")
        for src, versions in inventory.items():
            for v, fs in sorted(versions.items()):
                print(f"    {src:22} v{v}: {len(fs):>6,} files {sum(fs.values()):>13,} rows")

        t = time.time()
        tables = build_tables(spark, root, inventory, run.id)
        run.metrics["plan.seconds"] = round(time.time() - t)
        print(f"2 sources opened with explicit schemas ({time.time() - t:.1f}s)")
        bronze = namespace(args.env, "bronze")
        print(f"3 write, audit, publish into {bronze}")
        for name, (df, spec, date_col) in tables.items():
            t = time.time()
            expected = {f: n for fs in inventory[name].values() for f, n in fs.items()}
            use_packing(spark, name)
            rows = publish(df, f"{bronze}.{name}", run, reason=f"bronze {args.scope} load",
                           audit=counts_match(expected, date_col), partitioned_by=spec,
                           write_options=NO_SHUFFLE_WRITE if name in NO_SHUFFLE_TABLES else None)
            secs = time.time() - t
            run.metrics[f"{name}.files"] = len(expected)
            run.metrics[f"{name}.rows"] = rows
            run.metrics[f"{name}.seconds"] = round(secs)
            print(f"    {name:22} {len(expected):>6,} files {rows:>13,} rows = raw  ({secs:.1f}s)")
        run.metrics["total.seconds"] = round(time.time() - t_run)
        run.succeed()
        print(f"succeeded in {time.time() - t_run:.1f}s")
    except Exception as e:
        run.metrics["total.seconds"] = round(time.time() - t_run)
        run.fail(f"{type(e).__name__}: {e}")
        print(f"FAILED after {time.time() - t_run:.1f}s: {type(e).__name__}: {e}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
