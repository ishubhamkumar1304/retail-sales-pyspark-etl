"""Local batch ETL with auditable rejects and reconciled Parquet outputs."""
import argparse
import json
import logging
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F

ROOT = Path(__file__).resolve().parent
ORDER_COLUMNS = ["order_id", "product_id", "order_date", "quantity", "unit_price"]
PRODUCT_COLUMNS = ["product_id", "category"]
LOGGER = logging.getLogger("retail_etl")


def read_csv(spark, path, fields):
    data = spark.read.option("header", True).option("mode", "FAILFAST").csv(str(path))
    if data.columns != fields:
        raise ValueError(f"{path.name}: expected columns {fields}, got {data.columns}")
    return data.select(*(F.trim(F.col(field)).alias(field) for field in fields))


def classify(orders, products):
    missing = lambda name: F.col(name).isNull() | (F.col(name) == "")
    invalid_catalog = products.filter(missing("product_id") | missing("category"))
    duplicates = products.groupBy("product_id").count().filter("count > 1")
    if invalid_catalog.take(1) or duplicates.take(1):
        raise ValueError("Product catalog must have unique, nonblank IDs and categories.")

    records = (orders
               .withColumn("sale_date", F.expr("try_cast(order_date AS DATE)"))
               .withColumn("units", F.expr("try_cast(quantity AS INT)"))
               .withColumn("price", F.expr("try_cast(unit_price AS DECIMAL(12,2))"))
               .withColumn("id_count", F.count("*").over(Window.partitionBy("order_id")))
               .join(F.broadcast(products), "product_id", "left"))

    valid_date = F.col("order_date").rlike(r"^\d{4}-\d{2}-\d{2}$") & F.col("sale_date").isNotNull()
    valid_quantity = F.col("quantity").rlike(r"^\d+$") & (F.col("units") > 0)
    valid_price = F.col("unit_price").rlike(r"^\d+(\.\d{1,2})?$") & (F.col("price") > 0)
    return records.withColumn("reject_reason",
        F.when(missing("order_id"), "MISSING_ORDER_ID")
        .when(F.col("id_count") > 1, "DUPLICATE_ORDER_ID")
        .when(~F.coalesce(valid_date, F.lit(False)), "INVALID_DATE")
        .when(~F.coalesce(valid_quantity, F.lit(False)), "INVALID_QUANTITY")
        .when(~F.coalesce(valid_price, F.lit(False)), "INVALID_PRICE")
        .when(F.col("category").isNull(), "UNKNOWN_PRODUCT"))


def run(spark, orders_path, products_path, output_root, *, volume_mode=False):
    started = time.monotonic()
    output_root.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid4().hex[:8]
    destination = output_root / run_id
    stage = destination if volume_mode else output_root / f".{run_id}.partial"
    stage.mkdir()
    classified = None
    try:
        orders = read_csv(spark, orders_path, ORDER_COLUMNS)
        products = read_csv(spark, products_path, PRODUCT_COLUMNS)
        classified = classify(orders, products).persist(StorageLevel.MEMORY_AND_DISK)
        accepted = (classified.filter(F.col("reject_reason").isNull())
                    .select("order_id", "product_id", "category", "sale_date", "units", "price")
                    .withColumn("revenue", F.col("units") * F.col("price")))
        rejected = classified.filter(F.col("reject_reason").isNotNull()).select(*ORDER_COLUMNS, "reject_reason")
        daily = (accepted.groupBy("sale_date", "category")
                 .agg(F.count("*").alias("order_count"), F.sum("revenue").alias("revenue")))

        for name, frame in {"accepted": accepted, "rejected": rejected, "daily_sales": daily}.items():
            frame.write.parquet(str(stage / name))
            # Reconcile the stored tables, not just the projected in-memory frames.
            spark.read.parquet(str(stage / name)).createOrReplaceTempView(name)
        orders.agg(F.count("*").alias("input_rows")).createOrReplaceTempView("input_counts")
        result = spark.sql((ROOT / "sql/reconcile.sql").read_text(encoding="utf-8")).first().asDict()
        if not all(result[key] for key in ("count_balanced", "report_count_balanced", "revenue_balanced")):
            raise ValueError(f"Reconciliation failed: {result}")
        reason_counts = {row.reject_reason: row["count"]
                         for row in spark.table("rejected").groupBy("reject_reason").count().collect()}
        result.update(run_id=run_id, status="succeeded", elapsed_seconds=round(time.monotonic() - started, 2),
                      reason_counts=reason_counts)
        (stage / "run.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
        if not volume_mode:
            stage.rename(destination)
        LOGGER.info("Run complete %s", json.dumps(result, default=str))
        return destination
    except Exception as error:
        shutil.rmtree(stage, ignore_errors=True)
        failure = {"run_id": run_id, "status": "failed", "error": str(error),
                   "elapsed_seconds": round(time.monotonic() - started, 2)}
        (output_root / f"{run_id}.failed.json").write_text(json.dumps(failure, indent=2), encoding="utf-8")
        LOGGER.exception("Run %s failed", run_id)
        raise
    finally:
        if classified is not None:
            classified.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", type=Path, default=ROOT / "data/orders.csv")
    parser.add_argument("--products", type=Path, default=ROOT / "data/products.csv")
    parser.add_argument("--output", type=Path, default=ROOT / "runs")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = (SparkSession.builder.master("local[2]").appName("RetailSparkETL")
             .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        print(run(spark, args.orders, args.products, args.output))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
