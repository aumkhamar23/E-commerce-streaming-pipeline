# Real-Time E-Commerce Streaming Pipeline

A beginner-friendly, fully local, 100% free/open-source data pipeline built as a
learning project and portfolio piece. It simulates an e-commerce checkout
service, streams every "order" through Kafka and Spark in real time onto a
live Grafana dashboard, and separately runs a daily Airflow batch job that
produces a clean end-of-day summary.

It's small enough to read end-to-end in one sitting, but touches five tools
that show up constantly in real data engineering job postings: **Kafka,
Spark Structured Streaming, PostgreSQL, Grafana, and Airflow** -- all wired
together with **Docker Compose**.

## What It Actually Does

1. A Python script (`producer/producer.py`) pretends to be a checkout
   service: every 1-2 seconds it invents one fake order (`order_id`,
   `user_id`, `product`, `amount`, `timestamp`) and publishes it to Kafka.
2. A PySpark Structured Streaming job (`spark/streaming_consumer.py`) reads
   that stream continuously and writes it into Postgres two ways: every raw
   order (for history/reporting), and a constantly-updated running total of
   sales per product (for the live dashboard).
3. Grafana reads that running-totals table and shows a dashboard that
   updates every 5 seconds -- open it and watch the bars grow while the
   producer runs.
4. Once a day, an Airflow DAG (`airflow/dags/daily_sales_aggregation_dag.py`)
   aggregates the previous day's orders into a final summary table, with
   real retry logic and a failure alert if it can't complete.

## Architecture

```
┌─────────────┐
│ producer.py │  invents 1 fake order every 1-2 seconds
└──────┬──────┘
       │ publishes JSON
       ▼
┌─────────────┐
│    Kafka    │  topic: "orders"
│ (+Zookeeper)│
└──────┬──────┘
       │ streamed continuously
       ▼
┌───────────────────────────┐
│  streaming_consumer.py     │  PySpark Structured Streaming
│  (runs as a plain script,  │  - raw sink            (every 5s)
│   not a container)         │  - running-total sink  (every 5s)
└──────────────┬─────────────┘
               │ writes
               ▼
┌─────────────────────────────────────────┐
│                 PostgreSQL                │
│  orders                            (raw)  │
│  product_sales_running_total      (live)  │
│  daily_sales_summary            (batch)   │
└─────────┬─────────────────────────┬───────┘
          │ reads, every 5s         │ reads + writes, once a day
          ▼                         ▼
┌───────────────────┐   ┌─────────────────────────────┐
│  Grafana :3000     │   │  Airflow :8080               │
│  live dashboard     │   │  daily_sales_aggregation DAG │
└───────────────────┘   └─────────────────────────────┘
```

Everything above the PostgreSQL box is **real-time** (seconds). Airflow, at
the bottom, is **batch** (once a day) -- real pipelines almost always have
both: realtime for "what's happening right now," batch for "give me a
trustworthy final number for a day that's actually over."

## What Each Tool Does, In Plain Language

- **Kafka** -- a postal service for data. Producers drop messages into a
  named "topic" (ours is `orders`); consumers read them back, in order.
  Producer and consumer never talk directly, only through Kafka -- so you
  can add more of either without anyone else needing to know.
- **Zookeeper** -- Kafka's "admin assistant" in this classic setup; Kafka
  needs it running to coordinate itself. You never interact with it
  directly.
- **PySpark Structured Streaming** -- treats the incoming Kafka topic as a
  table that keeps growing forever, and re-runs your query against it a
  little at a time ("micro-batches") as new rows arrive, instead of reading
  a fixed pile of data once like regular batch Spark does.
- **PostgreSQL** -- the database everything lands in. One open-source,
  battle-tested SQL database used as both the pipeline's destination and
  (to keep this project to one database instead of two) Airflow's own
  internal metadata store.
- **Grafana** -- a dashboard tool that connects to Postgres and draws
  live-updating charts from it, no manual clicking needed once it's
  configured (see `grafana/provisioning/`).
- **Apache Airflow** -- a scheduler for pipelines made of steps ("tasks")
  with dependencies between them ("DAGs" -- Directed Acyclic Graphs). It
  runs your code on a schedule, retries failures automatically, and gives
  you a web UI to see what succeeded, what failed, and why.
- **Docker Compose** -- describes every piece of infrastructure this
  project needs in one file (`docker-compose.yml`) and starts all of it,
  networked together, with one command.

## Project Structure

```
producer/
  producer.py          Kafka producer -- generates fake orders
  requirements.txt
spark/
  streaming_consumer.py  Spark Structured Streaming job (run as a script)
  requirements.txt
airflow/
  dags/
    daily_sales_aggregation_dag.py   the daily batch job
postgres/
  init.sql             creates all tables on first startup
grafana/
  provisioning/
    datasources/datasource.yml       auto-configures the Postgres connection
    dashboards/dashboards.yml        tells Grafana where to find dashboards
    dashboards/json/sales_dashboard.json   the actual dashboard
docker-compose.yml     Kafka, Zookeeper, Postgres, Grafana, Airflow
```

## Prerequisites

- **Docker Desktop** (running, with Compose v2 -- `docker compose version`)
- **Python 3.10+** on your host machine (for the producer and Spark scripts,
  which run outside Docker)
- **Java 17+** on your host machine (PySpark needs a JVM to run against)

## How To Run It

### 1. Start the Dockerized infrastructure

```bash
docker compose up -d
```

This brings up Zookeeper, Kafka, Postgres, Grafana, and Airflow
(`airflow-init` runs once to set up its database and admin user, then
`airflow-webserver` and `airflow-scheduler` start). First run pulls several
Docker images and can take a few minutes. Check everything is healthy:

```bash
docker compose ps
```

### 2. Set up a Python environment and run the producer

```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate

pip install -r producer/requirements.txt
python producer/producer.py
```

Leave this running -- you should see one fake order printed every 1-2
seconds. It's connecting to Kafka at `localhost:9092`.

### 3. Install Spark's dependencies and run the streaming consumer

In a **second terminal** (venv activated again):

```bash
pip install -r spark/requirements.txt
python spark/streaming_consumer.py
```

The first run downloads Spark's Kafka connector jar from Maven Central, so
it can take a minute or two before you see "Streaming consumer is running."
Once it is, you'll see log lines like `[batch N] wrote ... rows to
Postgres` every ~5 seconds.

### 4. Open Grafana

**http://localhost:3000** -- login `admin` / `admin`. The
"Real-Time Sales Per Product" dashboard is already provisioned; it should
be updating every 5 seconds as the producer and Spark job run.

### 5. Open Airflow

**http://localhost:8080** -- login `admin` / `admin`. You'll see the
`daily_sales_aggregation` DAG. New DAGs start **paused** -- toggle it on if
you want the scheduler to run it automatically once a day.

## Verifying It's Actually Working

```bash
# See raw messages flowing through Kafka
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic orders --from-beginning --max-messages 5

# Check what's landed in Postgres (note port 5433, not 5432 -- see Troubleshooting)
docker exec postgres psql -U pipeline -d streaming_pipeline \
  -c "SELECT COUNT(*) FROM orders;" \
  -c "SELECT * FROM product_sales_running_total ORDER BY running_total DESC;"
```

You can also point pgAdmin or any Postgres client at `localhost:5433`,
database `streaming_pipeline`, user `pipeline`, password `pipeline_pw`.

## Trying Out the Airflow DAG

Airflow schedules a DAG's run for a day only *after* that day is fully
over, so you don't need to wait until tomorrow to see it work -- trigger it
by hand from the UI (the ▶ button on the DAG page) or the CLI:

```bash
docker exec airflow-scheduler airflow dags trigger daily_sales_aggregation
```

Watch the **Grid view** in the UI: it goes light-yellow (running) then
green (success) for both tasks, and `daily_sales_summary` in Postgres gets
a new row per product.

### Seeing the retry + failure alert actually happen

The task checks an Airflow **Variable** called `SIMULATE_FAILURE` before it
does any real work, purely so you can watch the failure path on demand
instead of waiting for a genuine outage:

```bash
docker exec airflow-scheduler airflow variables set SIMULATE_FAILURE true
docker exec airflow-scheduler airflow dags trigger daily_sales_aggregation
```

In the Grid view, click the `aggregate_daily_sales` cell for that run and
open **Logs** -- you can flip between "Try 1 / 2 / 3" and watch it retry
twice (per `retries: 2` in the DAG) before giving up and logging a
`🚨 PIPELINE FAILURE ALERT` (see `alert_on_task_failure` in the DAG file).
The downstream `log_daily_summary` task correctly never runs, since its
upstream failed. Set the variable back when you're done:

```bash
docker exec airflow-scheduler airflow variables set SIMULATE_FAILURE false
```

## Troubleshooting

**Postgres connections fail from your host machine with "password
authentication failed," even though the password is right.** This happens
if you already have a *native* PostgreSQL installed on your machine bound
to the default port 5432 -- it silently intercepts connections meant for
the Docker container. That's why this project maps the container to host
port **5433** instead (see the `ports:` comment on the `postgres` service
in `docker-compose.yml`, and `PG_CONFIG["port"]` in
`spark/streaming_consumer.py`). Containers still reach Postgres on the
normal 5432 internally, via the `postgres` hostname -- only host-side tools
need the 5433 remap.

**Grafana rejects `admin` / `admin`.** This only happens if Grafana's data
volume already existed from a previous run with a different password (the
`GF_SECURITY_ADMIN_PASSWORD` env var only takes effect the very first time
the volume is created). Reset it with:

```bash
docker exec grafana grafana-cli admin reset-admin-password admin
```

**`airflow-webserver` container keeps restarting / reports unhealthy.** The
default 120-second gunicorn startup budget can be too tight when Kafka,
Spark, Postgres, and Grafana are all competing for resources at once. This
project already raises `AIRFLOW__WEBSERVER__WEB_SERVER_MASTER_TIMEOUT` to
300s and drops worker count to 2 in `docker-compose.yml` to give it more
room -- if it's still unhealthy on your machine, give Docker Desktop more
CPU/memory in its settings.

**`streaming_consumer.py` sits there for a while doing nothing at first
launch.** It's downloading Spark's Kafka connector jar from Maven Central
(`SPARK_KAFKA_PACKAGE` in the script) -- only happens once per machine
(cached afterward).

## Stopping The Project

Stop the producer and Spark consumer with `Ctrl+C` in their terminals, then:

```bash
docker compose down          # stops and removes containers, keeps data
docker compose down -v       # also wipes Postgres/Grafana data volumes
```
