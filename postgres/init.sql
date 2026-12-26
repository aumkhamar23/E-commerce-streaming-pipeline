-- This script runs ONCE, automatically, the very first time the Postgres
-- container starts (Postgres's docker image runs any .sql file it finds in
-- /docker-entrypoint-initdb.d/). It sets up our medallion architecture:
-- three schemas (bronze / silver / gold), each holding data at a different
-- stage of trust and cleanliness. Data only ever flows one direction:
-- bronze -> silver -> gold, never backwards.

-- =====================================================================
-- BRONZE -- the raw landing zone. Written directly by the Spark streaming
-- job, as close to "exactly what Kafka sent" as possible. If a value in
-- here is wrong, it was wrong at the source -- nothing upstream of bronze
-- ever transforms or validates anything.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS bronze.orders_raw (
    order_id     VARCHAR(50) PRIMARY KEY,
    user_id      VARCHAR(50) NOT NULL,
    product      VARCHAR(100) NOT NULL,
    amount       NUMERIC(10, 2) NOT NULL,
    order_ts     TIMESTAMP NOT NULL,
    inserted_at  TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_bronze_orders_order_ts ON bronze.orders_raw (order_ts);

-- =====================================================================
-- SILVER -- cleaned, validated, deduplicated, enriched. This is what the
-- Airflow ETL DAG (airflow/dags/daily_sales_aggregation_dag.py) builds
-- each day from bronze. Anything that fails validation is quarantined in
-- orders_rejected with a reason, instead of being silently dropped --
-- "dead-letter" style, so bad data is visible, not invisible.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS silver;

-- A tiny reference/dimension table used to both VALIDATE orders (a
-- product not found in here gets rejected -- catches typos or unexpected
-- values from upstream) and ENRICH them (unit_cost lets us compute a
-- margin per order, category lets us report sales by category, not just
-- by individual product).
CREATE TABLE IF NOT EXISTS silver.dim_product (
    product    VARCHAR(100) PRIMARY KEY,
    category   VARCHAR(50) NOT NULL,
    unit_cost  NUMERIC(10, 2) NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.orders_cleaned (
    order_id    VARCHAR(50) PRIMARY KEY,
    user_id     VARCHAR(50) NOT NULL,
    product     VARCHAR(100) NOT NULL,
    category    VARCHAR(50) NOT NULL,
    amount      NUMERIC(10, 2) NOT NULL,
    margin      NUMERIC(10, 2) NOT NULL,
    order_ts    TIMESTAMP NOT NULL,
    cleaned_at  TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_silver_orders_order_ts ON silver.orders_cleaned (order_ts);

-- Quarantine for anything the ETL rejected. (order_id, rejection_reason)
-- as the key means re-running the ETL for a day it already processed
-- won't create duplicate rejection rows.
CREATE TABLE IF NOT EXISTS silver.orders_rejected (
    order_id           VARCHAR(50) NOT NULL,
    user_id            VARCHAR(50),
    product            VARCHAR(100),
    amount             NUMERIC(12, 2),
    order_ts           TIMESTAMP,
    rejection_reason   VARCHAR(200) NOT NULL,
    rejected_at        TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (order_id, rejection_reason)
);

-- =====================================================================
-- GOLD -- business-ready aggregates, safe to point a dashboard or a
-- report at. Two tables here on purpose, built two different ways:
--   - product_sales_running_total is updated continuously by Spark,
--     straight from BRONZE, for the lowest possible latency (Grafana's
--     live dashboard reads this one).
--   - daily_sales_summary is built once a day by Airflow from the
--     VALIDATED silver layer, not raw bronze -- so the "official" daily
--     numbers are guaranteed to exclude bad data, at the cost of only
--     updating once a day instead of every few seconds.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.product_sales_running_total (
    product        VARCHAR(100) PRIMARY KEY,
    total_orders   INTEGER NOT NULL DEFAULT 0,
    running_total  NUMERIC(12, 2) NOT NULL DEFAULT 0,
    last_updated   TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gold.daily_sales_summary (
    summary_date     DATE NOT NULL,
    product          VARCHAR(100) NOT NULL,
    category         VARCHAR(50) NOT NULL,
    total_orders     INTEGER NOT NULL,
    total_sales      NUMERIC(12, 2) NOT NULL,
    avg_order_value  NUMERIC(12, 2) NOT NULL,
    total_margin     NUMERIC(12, 2) NOT NULL,
    created_at       TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (summary_date, product)
);

-- Seed the product dimension -- matches producer/producer.py's PRODUCTS
-- list. Costs/categories are illustrative (this is fake demo data), but
-- structurally this is a real dimension table: whatever the ETL can't
-- find a matching row for here gets rejected, not guessed at.
INSERT INTO silver.dim_product (product, category, unit_cost) VALUES
    ('Wireless Mouse',               'Accessories', 12.00),
    ('Mechanical Keyboard',          'Accessories', 45.00),
    ('USB-C Hub',                    'Accessories', 15.00),
    ('Laptop Stand',                 'Accessories', 18.00),
    ('Noise Cancelling Headphones',  'Audio',       60.00),
    ('Webcam',                       'Accessories', 20.00),
    ('Portable SSD',                 'Storage',     55.00),
    ('Monitor Arm',                  'Accessories', 25.00),
    ('Bluetooth Speaker',            'Audio',       30.00),
    ('Smartwatch',                   'Wearables',   70.00)
ON CONFLICT (product) DO NOTHING;

-- Airflow needs its own database to store ITS OWN metadata (DAG run
-- history, task states, users, etc.) -- completely separate from the
-- bronze/silver/gold pipeline data above. Rather than run a whole second
-- Postgres container just for that, we reuse this one and give Airflow
-- its own database inside it.
CREATE DATABASE airflow OWNER pipeline;
