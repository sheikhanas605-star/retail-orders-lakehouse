"""Bronze -> silver with PySpark, for one run date or a range of them.

    python -m spark.bronze_to_silver --date 2026-12-14 --lake ./lake
    python -m spark.bronze_to_silver --start 2026-11-15 --end 2026-12-14 --lake ./lake

For each table it reads bronze/<table>/dt=<date>/ and:
  1. cleans: casts every column to a fixed type, trims text, lowercases emails (blank -> null)
  2. flags bad rows with a reason:
       missing_key              a primary or foreign key is empty
       bad_qty                  an order item with qty <= 0
       duplicate_payment_event  the same payment sent twice (same order, method, amount, time)
       older_version            an older copy of a key that appears twice in the same date
  3. writes good rows to silver/<table>/ and flagged rows to quarantine/<table>/,
     both partitioned by dt, replacing only the dates processed (dynamic partition overwrite)
  4. checks silver rows + quarantine rows = bronze rows, and exits with an error if not

Every rule works within one date, so a range gives exactly the same result as running
the dates one by one. Picking the latest version of a key across dates is left to dbt.

The same file runs as an AWS Glue job: Glue passes --date/--lake plus some arguments of
its own (such as --JOB_NAME), which are ignored.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
from functools import reduce

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

MONEY = "decimal(10,2)"

# Per table: the primary key, columns that must not be empty, the column that says which
# copy of a key is newest (None when rows never change), and every column with its type.
TABLES: dict[str, dict] = {
    "customers": {
        "key": "customer_id",
        "required": ["customer_id"],
        "newest_by": "updated_at",
        "columns": {
            "customer_id": "bigint", "name": "string", "email": "string", "city": "string",
            "tier": "string", "created_at": "timestamp", "updated_at": "timestamp",
        },
    },
    "products": {
        "key": "product_id",
        "required": ["product_id"],
        "newest_by": "updated_at",
        "columns": {
            "product_id": "bigint", "name": "string", "category": "string", "brand": "string",
            "price": MONEY, "created_at": "timestamp", "updated_at": "timestamp",
        },
    },
    "orders": {
        "key": "order_id",
        "required": ["order_id", "customer_id"],
        "newest_by": "updated_at",
        "columns": {
            "order_id": "bigint", "customer_id": "bigint", "order_ts": "timestamp",
            "status": "string", "updated_at": "timestamp",
        },
    },
    "order_items": {
        "key": "order_item_id",
        "required": ["order_item_id", "order_id", "product_id"],
        "newest_by": None,
        "columns": {
            "order_item_id": "bigint", "order_id": "bigint", "product_id": "bigint",
            "qty": "int", "unit_price": MONEY,
        },
    },
    "payments": {
        "key": "payment_id",
        "required": ["payment_id", "order_id"],
        "newest_by": "updated_at",
        "columns": {
            "payment_id": "bigint", "order_id": "bigint", "method": "string",
            "amount": MONEY, "paid_ts": "timestamp", "updated_at": "timestamp",
        },
    },
}


def clean(df: DataFrame, table: str) -> DataFrame:
    """Fixed column order and types, trimmed text, lowercased emails. Keeps the dt column."""
    columns = TABLES[table]["columns"]
    out = []
    for name, dtype in columns.items():
        col = F.col(name).cast(dtype)
        if dtype == "string":
            col = F.trim(col)
        if name == "email":
            col = F.lower(col)
            col = F.when(col == "", None).otherwise(col)
        out.append(col.alias(name))
    return df.select(*out, F.col("dt").cast("date").alias("dt"))


def flag_bad_rows(df: DataFrame, table: str) -> DataFrame:
    """Adds a `reason` column: the first rule a row breaks, or null for a good row.

    Windows are partitioned by dt as well, so each date is judged on its own.
    """
    spec = TABLES[table]
    checks = [(reduce(lambda a, b: a | b, [F.col(c).isNull() for c in spec["required"]]), "missing_key")]

    if table == "order_items":
        checks.append((F.col("qty") <= 0, "bad_qty"))

    if table == "payments":
        # The same event sent twice gets two payment_ids; keep the first one.
        same_event = Window.partitionBy("dt", "order_id", "method", "amount", "paid_ts").orderBy("payment_id")
        df = df.withColumn("_event_rank", F.row_number().over(same_event))
        checks.append((F.col("_event_rank") > 1, "duplicate_payment_event"))

    # ROW_NUMBER() OVER (PARTITION BY dt, key ORDER BY updated_at DESC): 1 = the newest copy.
    order = F.col(spec["newest_by"]).desc_nulls_last() if spec["newest_by"] else F.col(spec["key"])
    newest_first = Window.partitionBy("dt", spec["key"]).orderBy(order)
    df = df.withColumn("_copy_rank", F.row_number().over(newest_first))
    checks.append((F.col("_copy_rank") > 1, "older_version"))

    reason = None
    for condition, label in checks:
        reason = F.when(condition, label) if reason is None else reason.when(condition, label)
    return df.withColumn("reason", reason).drop("_event_rank", "_copy_rank")


def split(df: DataFrame, table: str) -> tuple[DataFrame, DataFrame]:
    """(silver rows, quarantine rows) from a bronze DataFrame that has a dt column."""
    flagged = flag_bad_rows(clean(df, table), table)
    silver = flagged.filter(F.col("reason").isNull()).drop("reason")
    quarantine = flagged.filter(F.col("reason").isNotNull())
    return silver, quarantine


def lake_path(lake: str, *parts: str) -> str:
    if "://" not in lake:
        lake = os.path.abspath(lake)
    return "/".join([lake.rstrip("/"), *parts])


def run(spark: SparkSession, lake: str, days: list[dt.date], tables: list[str]) -> bool:
    ok = True
    print(f"{'table':<12} {'bronze':>8} {'silver':>8} {'quarantine':>11}  reasons")
    for table in tables:
        base = lake_path(lake, "bronze", table)
        bronze = (
            spark.read.option("basePath", base)
            .parquet(*[f"{base}/dt={day.isoformat()}" for day in days])
            .cache()
        )
        silver, quarantine = split(bronze, table)
        quarantine = quarantine.cache()

        for data, layer in ((silver, "silver"), (quarantine, "quarantine")):
            # repartition("dt"): all rows of a date go to one task, so each date is one file,
            # not one small file per shuffle partition.
            (data.repartition("dt").write.mode("overwrite")
             .partitionBy("dt").parquet(lake_path(lake, layer, table)))

        n_bronze, n_silver, n_quarantine = bronze.count(), silver.count(), quarantine.count()
        reasons = {r["reason"]: r["count"] for r in quarantine.groupBy("reason").count().collect()}
        match = n_silver + n_quarantine == n_bronze
        ok &= match
        print(f"{table:<12} {n_bronze:>8} {n_silver:>8} {n_quarantine:>11}  "
              f"{reasons or '-'}{'' if match else '  MISMATCH'}")
        bronze.unpersist()
        quarantine.unpersist()
    return ok


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("bronze_to_silver")
        # Overwrite only the dt folders being written, never the whole table.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Same clock locally and on Glue, so timestamps never shift.
        .config("spark.sql.session.timeZone", "UTC")
        # A day is a few thousand rows: 8 shuffle partitions instead of the default 200.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def main() -> None:
    # allow_abbrev=False: never match one of Glue's own arguments to ours by prefix.
    parser = argparse.ArgumentParser(description="Bronze -> silver for one or more run dates.", allow_abbrev=False)
    parser.add_argument("--date", type=dt.date.fromisoformat, help="a single run date, YYYY-MM-DD")
    parser.add_argument("--start", type=dt.date.fromisoformat, help="first run date of a range")
    parser.add_argument("--end", type=dt.date.fromisoformat, help="last run date of a range (inclusive)")
    parser.add_argument("--lake", default=os.environ.get("LAKE_URI", "./lake"),
                        help="lake root: a folder or s3://bucket (default: $LAKE_URI)")
    parser.add_argument("--tables", default=",".join(TABLES), help="comma-separated tables (default: all)")
    args, _glue_args = parser.parse_known_args()  # Glue adds --JOB_NAME and others

    if args.date:
        start = end = args.date
    elif args.start and args.end:
        start, end = args.start, args.end
    else:
        parser.error("give --date, or both --start and --end")
    days = [start + dt.timedelta(days=i) for i in range((end - start).days + 1)]
    tables = [t.strip() for t in args.tables.split(",") if t.strip()]
    unknown = set(tables) - set(TABLES)
    if unknown:
        parser.error(f"unknown tables: {', '.join(sorted(unknown))}")

    spark = spark_session()
    try:
        ok = run(spark, args.lake, days, tables)
    finally:
        spark.stop()
    if not ok:
        sys.exit(1)  # on success just return: Glue can mark an explicit sys.exit(0) as failed


if __name__ == "__main__":
    main()
