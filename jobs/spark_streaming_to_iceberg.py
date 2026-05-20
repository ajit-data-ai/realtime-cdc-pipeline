"""
Spark Structured Streaming job: Kafka CDC events → Apache Iceberg on S3/MinIO.

Reads Debezium-unwrapped Avro events from three Kafka topics (orders,
customers, products), applies MERGE semantics on the Iceberg table using
micro-batch foreachBatch, and writes to a lakehouse on S3 (or local MinIO
in dev).

Run:
    spark-submit \
        --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,\
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,\
io.confluent:kafka-schema-registry-client:7.6.0 \
        jobs/spark_streaming_to_iceberg.py \
        --config config/pipeline_config.yaml
"""

from __future__ import annotations

import argparse
import logging
import yaml
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.types import StructType, StructField, StringType, LongType

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

ICEBERG_CATALOG = "iceberg"
DB = "cdc_lakehouse"


def build_spark(config: dict) -> SparkSession:
    s3_cfg = config["storage"]
    spark = (
        SparkSession.builder.appName("CDC-to-Iceberg")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "hadoop")
        .config("spark.sql.catalog.iceberg.warehouse", s3_cfg["warehouse_path"])
        .config("spark.hadoop.fs.s3a.endpoint", s3_cfg.get("s3_endpoint", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", s3_cfg.get("access_key", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", s3_cfg.get("secret_key", "minioadmin"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def ensure_tables(spark: SparkSession) -> None:
    """Create Iceberg tables if they don't exist yet."""
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {ICEBERG_CATALOG}.{DB}")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {ICEBERG_CATALOG}.{DB}.orders (
            order_id     BIGINT,
            customer_id  BIGINT,
            product_id   BIGINT,
            quantity     INT,
            unit_price   DOUBLE,
            status       STRING,
            created_at   TIMESTAMP,
            updated_at   TIMESTAMP,
            _op          STRING,
            _ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(updated_at))
        TBLPROPERTIES (
            'write.metadata.delete-after-commit.enabled' = 'true',
            'write.metadata.previous-versions-max' = '5'
        )
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {ICEBERG_CATALOG}.{DB}.customers (
            customer_id  BIGINT,
            email        STRING,
            full_name    STRING,
            country      STRING,
            tier         STRING,
            created_at   TIMESTAMP,
            updated_at   TIMESTAMP,
            _op          STRING,
            _ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (country)
        TBLPROPERTIES (
            'write.upsert.enabled' = 'true'
        )
    """)


def merge_batch(target_table: str, id_col: str):
    """Return a foreachBatch function that upserts a micro-batch into Iceberg."""

    def _merge(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        batch_df = batch_df.withColumn("_ingested_at", F.current_timestamp())

        # Deletes arrive with _op = 'd'; everything else is an upsert.
        deletes = batch_df.filter(F.col("_op") == "d")
        upserts = batch_df.filter(F.col("_op") != "d")

        target = f"{ICEBERG_CATALOG}.{DB}.{target_table}"

        if not upserts.isEmpty():
            upserts.createOrReplaceTempView("cdc_batch")
            spark = upserts.sparkSession
            spark.sql(f"""
                MERGE INTO {target} t
                USING cdc_batch s ON t.{id_col} = s.{id_col}
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
            logger.info("Batch %d: upserted %d rows into %s", batch_id, upserts.count(), target)

        if not deletes.isEmpty():
            id_list = ", ".join(str(r[id_col]) for r in deletes.select(id_col).collect())
            upserts.sparkSession.sql(
                f"DELETE FROM {target} WHERE {id_col} IN ({id_list})"
            )
            logger.info("Batch %d: deleted %d rows from %s", batch_id, deletes.count(), target)

    return _merge


def read_topic(spark: SparkSession, config: dict, topic: str) -> DataFrame:
    kafka_cfg = config["kafka"]
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_cfg["bootstrap_servers"])
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("value"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )


def main(args):
    with open(args.config) as f:
        config = yaml.safe_load(f)

    spark = build_spark(config)
    ensure_tables(spark)

    checkpoint_base = config["streaming"]["checkpoint_path"]

    orders_stream = (
        read_topic(spark, config, "cdc.public.orders")
        .select(F.from_json(F.col("value").cast("string"), "order_id BIGINT, customer_id BIGINT, product_id BIGINT, quantity INT, unit_price DOUBLE, status STRING, created_at STRING, updated_at STRING, __op STRING, __ts_ms BIGINT").alias("d"))
        .select(
            F.col("d.order_id"),
            F.col("d.customer_id"),
            F.col("d.product_id"),
            F.col("d.quantity"),
            F.col("d.unit_price"),
            F.col("d.status"),
            F.to_timestamp("d.created_at").alias("created_at"),
            F.to_timestamp("d.updated_at").alias("updated_at"),
            F.col("d.__op").alias("_op"),
        )
        .writeStream
        .foreachBatch(merge_batch("orders", "order_id"))
        .option("checkpointLocation", f"{checkpoint_base}/orders")
        .trigger(processingTime="30 seconds")
        .start()
    )

    customers_stream = (
        read_topic(spark, config, "cdc.public.customers")
        .select(F.from_json(F.col("value").cast("string"), "customer_id BIGINT, email STRING, full_name STRING, country STRING, tier STRING, created_at STRING, updated_at STRING, __op STRING").alias("d"))
        .select(
            F.col("d.customer_id"),
            F.col("d.email"),
            F.col("d.full_name"),
            F.col("d.country"),
            F.col("d.tier"),
            F.to_timestamp("d.created_at").alias("created_at"),
            F.to_timestamp("d.updated_at").alias("updated_at"),
            F.col("d.__op").alias("_op"),
        )
        .writeStream
        .foreachBatch(merge_batch("customers", "customer_id"))
        .option("checkpointLocation", f"{checkpoint_base}/customers")
        .trigger(processingTime="30 seconds")
        .start()
    )

    logger.info("Streaming jobs started. Awaiting termination.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/pipeline_config.yaml")
    main(parser.parse_args())
