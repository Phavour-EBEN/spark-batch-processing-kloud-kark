"""Shared pieces of the Kloud Kart pipeline jobs.

- get_spark(): the same session settings for every job (UTC session time zone).
- The raw schemas, one per source and era. Each one is the single definition used both to
  check a file's footer before reading and to read it: explicit schemas, no inference, no
  merging (brief).
- Run: the audit run log of ADR-003. Append-only: one row when a run starts, one when it
  ends. A run with a "started" row and no end row is a run that died.
- publish(): write-audit-publish through an Iceberg branch. The new table version is written
  to a hidden branch, checked there, and only then made the live version, so readers never
  see a version that failed its checks (ADR-003).
"""
import datetime as dt
import uuid

from pyspark.sql import SparkSession, functions as F, types as T

UTC = dt.timezone.utc


def get_spark(app_name):
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def namespace(env, layer):
    """lake.bronze for the full history; lake.dev_bronze (etc.) for smaller copies."""
    return f"lake.{layer}" if env == "full" else f"lake.{env}_{layer}"


# ---- raw schemas, one per source and era --------------------------------------------------

def _schema(*fields):
    return T.StructType([T.StructField(name, typ, True) for name, typ in fields])


S, I, L, D = T.StringType(), T.IntegerType(), T.LongType(), T.DoubleType()
TS, NTZ, DATE = T.TimestampType(), T.TimestampNTZType(), T.DateType()
MONEY = T.DecimalType(12, 2)

# old storefront (until 11 Jul 2025): wall-clock time, prices in cedis
LEGACY_EVENTS = _schema(("event_id", S), ("session_id", S), ("customer_id", L), ("product_id", I),
                        ("event_type", S), ("event_ts", NTZ), ("price_ghs", D), ("device", S),
                        ("city", S), ("referrer", S), ("order_id", S))
# new storefront (from 14 Jul 2025): UTC instants, prices in pesewas, app version
PLATFORM_EVENTS = _schema(("event_id", S), ("session_id", S), ("customer_id", L), ("product_id", I),
                          ("event_type", S), ("event_ts", TS), ("price_pesewas", L), ("device", S),
                          ("city", S), ("referrer", S), ("order_id", S), ("app_version", S))


def _orders(customer_type):
    return _schema(("order_id", S), ("line_no", I), ("customer_id", customer_type), ("product_id", I),
                   ("quantity", I), ("unit_price_ghs", MONEY), ("discount_ghs", MONEY),
                   ("promo_code", S), ("order_ts", NTZ), ("channel", S), ("city", S),
                   ("status", S), ("exported_at", NTZ))


ORDERS_V1 = _orders(L)   # exports up to 2 Jul 2025: customer_id 1234
ORDERS_V2 = _orders(S)   # exports from 2 Aug 2025: customer_id "C0001234" (F-07)

PRODUCTS = _schema(("product_id", I), ("product_name", S), ("category", S), ("subcategory", S),
                   ("brand", S), ("list_price_ghs", MONEY), ("launched_on", DATE))
PROMOTIONS = _schema(("promo_code", S), ("promo_name", S), ("category", S), ("hero_product_id", I),
                     ("discount_pct", I), ("starts_at_local", NTZ), ("ends_at_local", NTZ))
CORRECTIONS = _schema(("order_id", S), ("line_no", I), ("correct_discount_ghs", MONEY),
                      ("reason", S), ("raised_on", DATE))

# How each Spark type is stored in the generator's Parquet files (as pyarrow names it).
_ARROW = {T.StringType: "string", T.IntegerType: "int32", T.LongType: "int64",
          T.DoubleType: "double", T.TimestampType: "timestamp[us, tz=UTC]",
          T.TimestampNTZType: "timestamp[us]", T.DateType: "date32[day]"}


def arrow_signature(schema):
    """The (column, stored type) list a Parquet file must have to be read with `schema`."""
    sig = []
    for f in schema.fields:
        t = f.dataType
        stored = (f"decimal128({t.precision}, {t.scale})" if isinstance(t, T.DecimalType)
                  else _ARROW[type(t)])
        sig.append((f.name, stored))
    return tuple(sig)


# ---- audit run log (ADR-003) -------------------------------------------------------------

RUN_LOG_SCHEMA = T.StructType([
    T.StructField("run_id", S), T.StructField("job", S), T.StructField("env", S),
    T.StructField("scope", S), T.StructField("event", S), T.StructField("at", TS),
    T.StructField("code_version", S), T.StructField("metrics", T.MapType(S, L)),
    T.StructField("message", S)])


class Run:
    """One pipeline run. Appends 'started', then 'succeeded' or 'failed', to the run log."""

    def __init__(self, spark, env, job, scope, code_version):
        now = dt.datetime.now(UTC)
        self.spark, self.env, self.job, self.scope = spark, env, job, scope
        self.code_version = code_version
        self.id = f"{job}_{now:%Y%m%d_%H%M%S}_{uuid.uuid4().hex[:6]}"
        self.metrics = {}
        audit_ns = namespace(env, "audit")
        self.table = f"{audit_ns}.pipeline_runs"
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {audit_ns}")
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {self.table} (
                        run_id STRING, job STRING, env STRING, scope STRING, event STRING,
                        at TIMESTAMP, code_version STRING, metrics MAP<STRING, BIGINT>,
                        message STRING)
                      USING iceberg""")

    def _log(self, event, message=None):
        row = (self.id, self.job, self.env, self.scope, event, dt.datetime.now(UTC),
               self.code_version, {k: int(v) for k, v in self.metrics.items()}, message)
        self.spark.createDataFrame([row], RUN_LOG_SCHEMA).writeTo(self.table).append()

    def start(self):
        self._log("started")

    def succeed(self):
        self._log("succeeded")

    def fail(self, message):
        self._log("failed", message[:4000])

    def snapshot_properties(self, reason):
        """Notes attached to every table version this run writes: who, which code, why."""
        return {"run_id": self.id, "job": self.job, "scope": self.scope,
                "code_version": self.code_version, "reason": reason}


# ---- write-audit-publish ----------------------------------------------------------------

class AuditFailed(Exception):
    """A check on a staged table version failed; the live version was not changed."""


# Settings every pipeline table carries. snappy instead of Iceberg's default zstd: compressing
# was the largest per-row cost of a load, and snappy cut the write cost by about 40% for files
# about 38% larger (runtime_report.md, cost breakdown). Stored on the table, so later writes and
# the maintenance job's compaction use it too.
TABLE_PROPERTIES = {"write.parquet.compression-codec": "snappy"}

# Write options for input whose tasks each already hold rows of one month (or nearly): skip
# Iceberg's shuffle by partition and let each task write its rows straight out. fanout keeps one
# open file per partition a task meets. Only for such input; otherwise it makes many small files
# (runtime_report.md, tuning: run 2).
NO_SHUFFLE_WRITE = {"distribution-mode": "none", "fanout-enabled": "true"}


def stage(df, table, run, reason, partitioned_by=(), write_options=None, replace="all"):
    """Write `df` as the new version of `table` on a branch named after the run.

    Readers of the table see nothing of it until promote(). Returns the staged version as a
    DataFrame, for the audit. `write_options` are Iceberg write options, e.g.
    {"write-format": "parquet"}; none are used by default.
    replace="all" replaces the whole table; replace="partitions" replaces only the partitions
    `df` has rows in and leaves every other partition's files as they are (the single-month
    reprocess). Check the result with changed_partitions().
    """
    spark = df.sparkSession
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {table.rsplit('.', 1)[0]}")
    if not spark.catalog.tableExists(table):
        create = df.limit(0).writeTo(table).tableProperty("format-version", "2")
        if partitioned_by:
            create = create.partitionedBy(*partitioned_by)
        create.create()
    props = ", ".join(f"'{k}' = '{v}'" for k, v in TABLE_PROPERTIES.items())
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({props})")   # also fixes older tables
    branch = f"audit_{run.id}"
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH {branch}")
    write = df.writeTo(f"{table}.branch_{branch}")
    for key, value in (write_options or {}).items():
        write = write.option(key, value)
    for key, value in run.snapshot_properties(reason).items():
        write = write.option(f"snapshot-property.{key}", value)
    if replace == "partitions":
        write.overwritePartitions()
    else:
        write.overwrite(F.lit(True))
    return spark.table(f"{table}.branch_{branch}")


def changed_partitions(spark, table, run):
    """How many partitions the run's staged version changed, from the table's own history (the
    snapshot summary Iceberg writes with every commit)."""
    row = spark.sql(f"""SELECT s.summary FROM {table}.snapshots s JOIN {table}.refs r
                        ON s.snapshot_id = r.snapshot_id WHERE r.name = 'audit_{run.id}'""").first()
    return int(row["summary"].get("changed-partition-count", "-1"))


def promote(spark, table, run):
    """Make the run's staged version the live one (one atomic step) and drop its branch."""
    branch = f"audit_{run.id}"
    ident = table.split(".", 1)[1]          # the procedure wants it without the catalog
    spark.sql(f"CALL lake.system.fast_forward('{ident}', 'main', '{branch}')")
    spark.sql(f"ALTER TABLE {table} DROP BRANCH {branch}")


def publish(df, table, run, reason, audit, partitioned_by=(), write_options=None):
    """Replace `table` with `df`, but only if `audit(staged_df)` passes.

    1. stage: write the new version to a branch named after the run (invisible to readers);
    2. run `audit` on the branch; it raises AuditFailed if a check fails;
    3. promote: fast-forward the table's main branch to it and drop the branch.
    If the audit fails, the branch is kept so the bad version can be inspected, and main is
    untouched. Returns whatever `audit` returns. Jobs that write several tables which must
    go live together call stage() for all, audit all, then promote() all.
    """
    staged = stage(df, table, run, reason, partitioned_by, write_options)
    result = audit(staged)
    promote(df.sparkSession, table, run)
    return result
