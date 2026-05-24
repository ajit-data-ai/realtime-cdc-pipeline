# Real-time CDC Pipeline: Postgres → Debezium → Kafka → Apache Iceberg

A production-grade change-data-capture pipeline that streams row-level changes from a Postgres source database into an Apache Iceberg lakehouse on S3, with exactly-once MERGE semantics and daily compaction.

## Architecture

```
Postgres (WAL)
    │  logical replication slot
    ▼
Debezium (Kafka Connect)
    │  Avro events per operation (insert/update/delete)
    │  Schema Registry for schema evolution
    ▼
Kafka Topics
    │  cdc.public.orders
    │  cdc.public.customers
    │  cdc.public.products
    ▼
Spark Structured Streaming
    │  foreachBatch → MERGE INTO Iceberg
    │  30s micro-batches, exactly-once via checkpoints
    ▼
Apache Iceberg on S3/MinIO
    │  Partitioned by event date
    │  Hidden partitioning, schema evolution
    ▼
Query Engines (Spark / Trino / DuckDB)
```

## Key Design Decisions

**Why Debezium over polling?** Polling misses deletes and requires a `updated_at` column on every table. Debezium reads the Postgres WAL directly — it captures all operation types (insert, update, delete, truncate) with sub-second latency and no load on the source.

**Why Iceberg over Delta Lake?** Iceberg's open table format supports multiple query engines (Spark, Trino, Flink, DuckDB) without vendor lock-in. Hidden partitioning avoids the partition-column-in-query anti-pattern common in Hive-style tables.

**Exactly-once semantics:** Spark's structured streaming checkpoints record committed Kafka offsets. The foreachBatch MERGE is idempotent — re-processing the same batch produces the same result, so at-least-once delivery from Kafka is effectively exactly-once at the lakehouse layer.

**Schema evolution:** Debezium publishes schema changes to the Schema Registry before the data event. Iceberg handles additive column additions transparently; breaking changes require a manual migration step documented in `docs/schema-evolution.md`.

## Stack

| Component | Version | Role |
|---|---|---|
| Postgres | 15 | Source with WAL logical replication |
| Debezium | 2.6 | CDC connector reading Postgres WAL |
| Kafka + ZooKeeper | Confluent 7.6 | Event streaming backbone |
| Schema Registry | Confluent 7.6 | Avro schema versioning |
| Spark Structured Streaming | 3.5 | Stream processing + MERGE |
| Apache Iceberg | 1.5 | Open table format on S3 |
| MinIO | Latest | S3-compatible storage (dev) |

## Quick Start

```bash
# 1. Start the full stack
docker-compose up -d

# 2. Register the Debezium connector
bash scripts/register_connector.sh

# 3. Start the Spark streaming job
spark-submit \
    --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,\
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
    jobs/spark_streaming_to_iceberg.py \
    --config config/pipeline_config.yaml

# 4. Trigger a change in Postgres and watch it propagate
docker-compose exec postgres psql -U cdc_user -d source_db \
    -c "UPDATE orders SET status='shipped' WHERE order_id=1;"

# 5. Query the Iceberg table (in a Spark shell or Trino)
# SELECT * FROM iceberg.cdc_lakehouse.orders WHERE order_id=1;
```

## Monitoring

- **Kafka UI**: http://localhost:8080 — topic lag, consumer group offsets
- **Kafka Connect**: http://localhost:8083/connectors/postgres-cdc-connector/status
- **MinIO Console**: http://localhost:9001 — file layout in the lakehouse

## Maintenance

Daily compaction and snapshot expiry runs via the maintenance job:

```bash
spark-submit jobs/iceberg_maintenance.py \
    --config config/pipeline_config.yaml \
    --table orders,customers,products
```

This rewrites small files into 256MB sorted files (Z-ordered by `updated_at`) and expires old snapshots, keeping read performance stable as the table grows.

## Production Checklist

- [ ] Replace MinIO with AWS S3 / GCS (swap `fs.s3a.*` config)
- [ ] Add Kafka Connect distributed mode with 3+ worker nodes
- [ ] Enable Kafka topic replication factor ≥ 3
- [ ] Set up Schema Registry with auth for production topics
- [ ] Move Iceberg catalog from Hadoop to Glue / Hive Metastore / Nessie for multi-engine access
- [ ] Wire Spark streaming checkpoints to S3 (not local filesystem)
- [ ] Add Datadog / Prometheus metrics on consumer lag and batch latency
