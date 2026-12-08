import argparse
import logging
import time

from pathlib import Path
from datetime import date
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = Path(__file__).resolve().parent.parent

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)


def create_spark_session():
    return (
        SparkSession.builder
        .appName("RetailDataPipeline")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_data(spark, batch_date):
    raw_dir = (
        BASE_DIR / "data" / "raw"
        / f"batch_date={batch_date}"
    )

    customers = spark.read.csv(
        str(raw_dir / "customers.csv"),
        header=True,
        schema="""
            customer_id INT,
            name STRING,
            email STRING,
            city STRING,
            created_at STRING
        """,
        mode="FAILFAST"
    )

    products = spark.read.csv(
        str(raw_dir / "products.csv"),
        header=True,
        schema="""
            product_id INT,
            product_name STRING,
            category STRING,
            price DECIMAL(10,2),
            created_at STRING
        """,
        mode="FAILFAST"
    )

    orders = spark.read.csv(
        str(raw_dir / "orders.csv"),
        header=True,
        schema="""
            order_id INT,
            customer_id INT,
            product_id INT,
            quantity INT,
            unit_price DECIMAL(10,2),
            order_date STRING
        """,
        mode="FAILFAST"
    )

    logging.info("Source data loaded")

    return customers, products, orders


def transform_data(customers, products, orders):

    joined = (
        orders
        .join(
            customers.select("customer_id", "city"),
            "customer_id",
            "inner"
        )
        .join(
            products.select("product_id", "category"),
            "product_id",
            "inner"
        )
    )

    joined = joined.withColumn(
        "revenue",
        F.col("quantity") * F.col("unit_price")
    )

    return joined.groupBy("city", "category").agg(
        F.count("order_id").alias("total_orders"),
        F.sum("quantity").alias("total_quantity"),
        F.sum("revenue").alias("total_revenue")
    )


def write_output(result, batch_date):

    output_dir = (
        BASE_DIR / "data" / "processed"
        / f"batch_date={batch_date}"
    )

    (
        result
        .coalesce(1)
        .sortWithinPartitions("city", "category")
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(output_dir))
    )

    logging.info("Output saved: %s", output_dir)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch-date",
        required=True,
        type=date.fromisoformat
    )

    parser.add_argument(
        "--hold",
        type=int,
        default=0
    )

    args = parser.parse_args()

    if args.hold < 0:
        parser.error("--hold cannot be negative")

    spark = None

    try:
        spark = create_spark_session()
        spark.sparkContext.setLogLevel("WARN")

        logging.info("SparkSession started")

        customers, products, orders = read_data(
            spark, args.batch_date
        )

        result = transform_data(
            customers, products, orders
        )

        write_output(result, args.batch_date)

        result.orderBy("city", "category").show(
            10, truncate=False
        )

        logging.info(
            "Aggregated rows: %d", result.count()
        )

        if args.hold > 0:
            logging.info(
                "Holding process for %d seconds",
                args.hold
            )
            time.sleep(args.hold)

        logging.info("Transformation successful")

    except Exception:
        logging.exception("Transformation failed")
        raise

    finally:
        if spark is not None:
            spark.stop()
            logging.info("SparkSession stopped")


if __name__ == "__main__":
    main()
