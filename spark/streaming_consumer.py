"""
streaming_consumer.py -- reads the live order stream from Kafka, computes a
running total of sales per product, and writes results into PostgreSQL.

=====================================================================
WHAT IS "SPARK STRUCTURED STREAMING"? (read this if you're new to it)
=====================================================================
Regular ("batch") Spark reads a fixed pile of data once, processes it, and
finishes. STREAMING Spark instead treats an incoming feed of data (here,
our Kafka topic) as a table that keeps growing forever, and it re-runs your
query against it over and over, a little at a time, as new rows arrive.
Each "a little at a time" run is called a MICRO-BATCH.

This script sets up TWO streaming queries that both read from the same
Kafka topic:

  1. BRONZE SINK: every order event, written as-is into `bronze.orders_raw`
     -- our medallion architecture's raw landing zone (see postgres/init.sql).
     Nothing here is cleaned or validated; that happens later, in Airflow's
     daily ETL, which reads bronze and produces a validated `silver` layer.

  2. GOLD SINK: a running SUM of `amount` and COUNT of orders, grouped by
     `product`, written into `gold.product_sales_running_total`. This is a
     second, *independent* gold table -- built straight from bronze for the
     lowest possible latency, not from the validated silver layer. Grafana
     reads THIS table for the live dashboard. The tradeoff: it can reflect
     bad/unvalidated data for a few seconds until Airflow's daily run
     produces the "official", validated `gold.daily_sales_summary` number.

Both queries write to Postgres inside a callback called `foreachBatch`,
because Structured Streaming doesn't have a built-in Postgres "sink" --
`foreachBatch` hands us each micro-batch as a normal (non-streaming)
DataFrame, and we're free to do whatever we want with it, including
writing custom SQL.
=====================================================================
"""

import psycopg2
import psycopg2.extras
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, count, from_json, sum as spark_sum
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# --- Configuration ------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "orders"

PG_CONFIG = {
    "host": "localhost",
    # 5433, not the default 5432 -- see the port comment next to postgres
    # in docker-compose.yml for why.
    "port": 5433,
    "dbname": "streaming_pipeline",
    "user": "pipeline",
    "password": "pipeline_pw",
}

# The Kafka connector isn't bundled with plain `pip install pyspark` -- it's
# a separate library Spark needs to download (once) from Maven Central.
# Listing it here means we can just run `python streaming_consumer.py`
# instead of needing the more advanced `spark-submit --packages ...` command.
SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"

# The JSON "shape" of the messages our producer sends. Spark needs this
# explicitly -- unlike Python, it can't just guess the structure of JSON
# text on the fly while streaming.
ORDER_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("user_id", StringType()),
        StructField("product", StringType()),
        StructField("amount", DoubleType()),
        StructField("timestamp", StringType()),
    ]
)


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("EcommerceOrdersStreaming")
        .config("spark.jars.packages", SPARK_KAFKA_PACKAGE)
        # Streaming jobs run "forever", so Spark's default noisy INFO
        # logging gets old fast -- turn it down.
        .config("spark.sql.streaming.schemaInference", "true")
        .getOrCreate()
    )


def read_orders_stream(spark: SparkSession) -> DataFrame:
    """
    Opens a streaming read against the Kafka topic and parses each
    message's JSON body into proper columns.
    """
    raw_kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        # "earliest" = on first run, also pick up any messages the producer
        # already sent before Spark started (instead of only new ones).
        # After that, Spark tracks its own position via the checkpoint
        # directory below, so it never reprocesses the same message twice.
        .option("startingOffsets", "earliest")
        .load()
    )

    # Kafka gives us raw bytes in a column called `value`. We cast it to a
    # string, then use from_json() + our schema to turn it into real columns.
    orders_df = (
        raw_kafka_df.selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), ORDER_SCHEMA).alias("data"))
        .select("data.*")
        # Spark's timestamp cast understands the ISO-8601 format our
        # producer sends (e.g. "2026-09-04T09:50:20.662179+00:00").
        .withColumn("order_ts", col("timestamp").cast("timestamp"))
        .drop("timestamp")
    )
    return orders_df


def write_raw_orders_to_postgres(batch_df: DataFrame, batch_id: int) -> None:
    """
    Called once per micro-batch with the new raw order rows. Writes to
    bronze.orders_raw -- unvalidated, exactly what Kafka sent.

    We use `ON CONFLICT (order_id) DO NOTHING` so that if Spark ever
    reprocesses a message (its delivery guarantee is "at least once", not
    "exactly once"), we don't crash on a duplicate primary key -- we just
    silently skip the repeat. (This also means true duplicates can never
    actually reach bronze in this pipeline -- see the dedup comment in
    the Airflow DAG's silver-layer step for why we still defensively
    dedup there anyway.)
    """
    rows = batch_df.select("order_id", "user_id", "product", "amount", "order_ts").collect()
    if not rows:
        return

    # NOTE: collect() pulls all rows to this single driver process. That's
    # totally fine here because our stream is tiny (roughly one order every
    # 1-2 seconds). A high-volume production pipeline would instead write
    # each Spark partition to the database in parallel.
    with psycopg2.connect(**PG_CONFIG) as conn:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO bronze.orders_raw (order_id, user_id, product, amount, order_ts)
                VALUES %s
                ON CONFLICT (order_id) DO NOTHING
                """,
                [(r.order_id, r.user_id, r.product, r.amount, r.order_ts) for r in rows],
            )
    print(f"[batch {batch_id}] wrote {len(rows)} raw order row(s) to bronze.orders_raw")


def write_running_totals_to_postgres(batch_df: DataFrame, batch_id: int) -> None:
    """
    Called once per micro-batch with the FULL, up-to-date aggregate table
    (because our aggregation query uses outputMode="complete" -- see
    below). We "upsert" each product's row: insert it if it's new,
    otherwise update it in place.
    """
    rows = batch_df.collect()
    if not rows:
        return

    with psycopg2.connect(**PG_CONFIG) as conn:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO gold.product_sales_running_total
                    (product, total_orders, running_total, last_updated)
                VALUES %s
                ON CONFLICT (product) DO UPDATE SET
                    total_orders  = EXCLUDED.total_orders,
                    running_total = EXCLUDED.running_total,
                    last_updated  = NOW()
                """,
                [(r.product, r.total_orders, r.running_total, ) for r in rows],
                template="(%s, %s, %s, NOW())",
            )
    print(f"[batch {batch_id}] updated gold.product_sales_running_total for {len(rows)} product(s)")


def main():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")  # quiet down Spark's default chatter

    orders_df = read_orders_stream(spark)

    # Query 1: running total per product.
    # outputMode("complete") means: every micro-batch, give me the FULL
    # recomputed aggregate (not just what changed). That's required for
    # groupBy aggregations without a time window, and it's exactly what we
    # want since we're upserting a small "current totals" table anyway.
    running_totals_df = orders_df.groupBy("product").agg(
        count("*").alias("total_orders"),
        spark_sum("amount").alias("running_total"),
    )

    raw_query = (
        orders_df.writeStream.foreachBatch(write_raw_orders_to_postgres)
        .outputMode("append")
        .option("checkpointLocation", "spark/checkpoints/raw_orders")
        .trigger(processingTime="5 seconds")
        .start()
    )

    totals_query = (
        running_totals_df.writeStream.foreachBatch(write_running_totals_to_postgres)
        .outputMode("complete")
        .option("checkpointLocation", "spark/checkpoints/running_totals")
        .trigger(processingTime="5 seconds")
        .start()
    )

    print("Streaming consumer is running. Press Ctrl+C to stop.\n")
    # Blocks here, keeping both streaming queries alive, until one of them
    # stops (e.g. errors out) or the process is interrupted.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
