"""
Iceberg table maintenance job.

Runs compaction (rewrite small files into larger ones) and snapshot
expiry on a schedule. Should run daily after off-peak hours to keep
read performance consistent and control S3 storage costs.

Run:
    spark-submit jobs/iceberg_maintenance.py \
        --config config/pipeline_config.yaml \
        --table orders
"""

import argparse
import logging
import yaml

from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

CATALOG = "iceberg"
DB = "cdc_lakehouse"


def build_spark(config: dict) -> SparkSession:
    s3_cfg = config["storage"]
    return (
        SparkSession.builder.appName("Iceberg-Maintenance")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "hadoop")
        .config("spark.sql.catalog.iceberg.warehouse", s3_cfg["warehouse_path"])
        .config("spark.hadoop.fs.s3a.endpoint", s3_cfg.get("s3_endpoint", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", s3_cfg.get("access_key", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", s3_cfg.get("secret_key", "minioadmin"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .getOrCreate()
    )


def compact(spark: SparkSession, table: str, target_file_size_mb: int = 256) -> None:
    full_table = f"{CATALOG}.{DB}.{table}"
    logger.info("Compacting %s (target file size: %dMB)", full_table, target_file_size_mb)
    result = spark.sql(f"""
        CALL {CATALOG}.system.rewrite_data_files(
            table => '{DB}.{table}',
            strategy => 'sort',
            sort_order => 'zorder(updated_at)',
            options => map(
                'target-file-size-bytes', '{target_file_size_mb * 1024 * 1024}',
                'min-input-files', '5'
            )
        )
    """)
    row = result.collect()[0]
    logger.info("Compaction done — rewrote %d files (%d added, %d removed)",
                row["rewritten_data_files_count"],
                row["added_data_files_count"],
                row["rewritten_data_files_count"])


def expire_snapshots(spark: SparkSession, table: str, retain_last: int = 5) -> None:
    full_table = f"{CATALOG}.{DB}.{table}"
    logger.info("Expiring old snapshots on %s (retain last %d)", full_table, retain_last)
    spark.sql(f"""
        CALL {CATALOG}.system.expire_snapshots(
            table => '{DB}.{table}',
            retain_last => {retain_last},
            max_concurrent_deletes => 4
        )
    """)
    logger.info("Snapshot expiry complete")


def remove_orphan_files(spark: SparkSession, table: str) -> None:
    logger.info("Removing orphan files from %s.%s.%s", CATALOG, DB, table)
    spark.sql(f"""
        CALL {CATALOG}.system.remove_orphan_files(
            table => '{DB}.{table}',
            dry_run => false
        )
    """)


def main(args):
    with open(args.config) as f:
        config = yaml.safe_load(f)

    spark = build_spark(config)
    tables = args.table.split(",") if args.table else ["orders", "customers", "products"]

    for table in tables:
        compact(spark, table.strip())
        expire_snapshots(spark, table.strip())
        if args.remove_orphans:
            remove_orphan_files(spark, table.strip())

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/pipeline_config.yaml")
    parser.add_argument("--table", help="Comma-separated table names (default: all)")
    parser.add_argument("--remove-orphans", action="store_true")
    main(parser.parse_args())
