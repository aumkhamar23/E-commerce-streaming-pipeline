"""
daily_sales_aggregation_dag.py -- the daily batch ETL: bronze -> silver -> gold.

=====================================================================
WHAT IS AIRFLOW, AND WHAT IS A "DAG"? (read this if you're new to it)
=====================================================================
Kafka + Spark (the rest of this project) handle the REAL-TIME side: an
order happens, it's in Postgres within seconds -- but written straight to
`bronze.orders_raw`, unvalidated, exactly as Kafka sent it. Airflow handles
the BATCH side: once a day, look back at everything that happened, clean
it up properly, and produce a report you can actually trust.

A DAG ("Directed Acyclic Graph") is Airflow's name for "a pipeline made of
steps, where some steps depend on others, and there are no circular
dependencies." Each step is a TASK. This DAG has three, forming a classic
Extract-Transform-Load pipeline over our medallion architecture (see the
schema comments in postgres/init.sql for the full bronze/silver/gold
picture):

    extract_and_clean_to_silver  >>  load_gold_daily_summary  >>  log_daily_summary
    (Extract from bronze,             (Transform + Load:           (report on what
     validate + dedupe + enrich,       aggregate silver into        we just built)
     Load into silver)                 gold)

The ">>" means "the next task only runs after the previous one succeeds."
Airflow's scheduler runs this DAG on the schedule we give it (see
`schedule_interval` below), tracks whether each task succeeded or failed,
retries failures automatically, and gives you a web UI
(http://localhost:8080) to watch it all happen.
=====================================================================
"""

import logging
from datetime import datetime, timedelta

import psycopg2
import psycopg2.extras
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

# --- Configuration -------------------------------------------------------
# "postgres" (not "localhost") because this DAG runs INSIDE a Docker
# container on the same Docker network as the Postgres container -- same
# pattern Grafana's datasource.yml uses. Port 5432 is Postgres's normal
# port *inside* that network (the host-side 5433 remap in docker-compose.yml
# only matters for tools running directly on your Windows machine).
PG_CONFIG = {
    "host": "postgres",
    "port": 5432,
    "dbname": "streaming_pipeline",
    "user": "pipeline",
    "password": "pipeline_pw",
}

# Rows with an amount outside this range are almost certainly bad data
# (a decimal-point typo upstream, a corrupted message, etc.) rather than a
# real order, so the ETL quarantines them instead of trusting them.
MIN_VALID_AMOUNT = 0.01
MAX_VALID_AMOUNT = 10_000.00


def extract_and_clean_to_silver(ds: str, **_context) -> None:
    """
    EXTRACT: read every bronze.orders_raw row for `ds`.
    TRANSFORM: validate, dedupe, and enrich each row.
    LOAD: valid rows go to silver.orders_cleaned; anything that fails
    validation is quarantined in silver.orders_rejected with a reason,
    instead of being silently dropped.

    `ds` ("date stamp") is one of Airflow's built-in template variables --
    filled in with the DAG run's logical date as 'YYYY-MM-DD'. For a DAG
    scheduled "@daily", the run Airflow labels 2026-09-10 executes AFTER
    2026-09-10 is fully over -- so you're never processing a day that's
    still in progress.

    ---------------------------------------------------------------
    Validation rules
    ---------------------------------------------------------------
      - order_id / user_id / product must not be missing
      - amount must be a sane, positive number (see MIN/MAX_VALID_AMOUNT)
      - product must exist in silver.dim_product -- catches typos or
        unexpected values that never should have reached bronze
      - order_ts can't be implausibly in the future

    ---------------------------------------------------------------
    Deduplication
    ---------------------------------------------------------------
    Spark's bronze writer already enforces one row per order_id (an
    idempotent `ON CONFLICT (order_id) DO NOTHING` upsert), so in THIS
    pipeline, true duplicates can't actually reach bronze. We still dedup
    defensively here (`DISTINCT ON`, keeping the most-recently-inserted
    row per order_id) because in a lot of real systems bronze is an
    append-only log where the SAME event legitimately can appear more
    than once (retries, at-least-once redelivery, multiple ingestion
    paths) -- this is the standard pattern for that case, and it costs
    nothing to have as a safety net even when it's currently a no-op.

    ---------------------------------------------------------------
    DEMO HOOK: SIMULATE_FAILURE
    ---------------------------------------------------------------
    Real retry logic only shows itself when something actually fails, and
    waiting for a genuine outage isn't a great way to demo or learn it. So
    this task checks an Airflow Variable called SIMULATE_FAILURE (Admin >
    Variables in the UI, or `airflow variables set SIMULATE_FAILURE
    true`). When it's "true", this task raises an error every time it
    runs -- pretend it's "the orders database was briefly unreachable."
    That lets you watch, in the Airflow UI:
      1. the task fail,
      2. Airflow automatically retry it (default_args below: 2 retries,
         30s apart),
      3. after all retries are exhausted, the on_failure_callback (see
         `alert_on_task_failure` below) fire and log an alert.
    Set it back to "false" (the default) for normal operation.
    """
    if Variable.get("SIMULATE_FAILURE", default_var="false").strip().lower() == "true":
        raise RuntimeError(
            "Simulated failure (SIMULATE_FAILURE Airflow Variable is 'true'): "
            "pretend the orders database was unreachable. Set the Variable "
            "back to 'false' to let this task succeed again."
        )

    with psycopg2.connect(**PG_CONFIG) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (o.order_id)
                    o.order_id, o.user_id, o.product, o.amount, o.order_ts,
                    p.category, p.unit_cost
                FROM bronze.orders_raw o
                LEFT JOIN silver.dim_product p ON p.product = o.product
                WHERE o.order_ts::date = %s
                ORDER BY o.order_id, o.inserted_at DESC
                """,
                (ds,),
            )
            rows = cur.fetchall()

        if not rows:
            logging.info("No bronze orders found for %s -- nothing to clean.", ds)
            return

        cleaned, rejected = [], []
        now_utc = datetime.utcnow()
        for order_id, user_id, product, amount, order_ts, category, unit_cost in rows:
            reason = None
            if not order_id or not user_id or not product:
                reason = "missing required field"
            elif amount is None or amount < MIN_VALID_AMOUNT:
                reason = f"amount too low or missing: {amount}"
            elif amount > MAX_VALID_AMOUNT:
                reason = f"amount exceeds sane maximum: {amount}"
            elif order_ts is None or order_ts > now_utc + timedelta(minutes=5):
                reason = f"order_ts implausibly in the future: {order_ts}"
            elif category is None:
                # No match in silver.dim_product -- p.category came back
                # NULL from the LEFT JOIN.
                reason = f"unknown product not in dim_product: {product!r}"

            if reason:
                rejected.append((order_id, user_id, product, amount, order_ts, reason))
            else:
                margin = float(amount) - float(unit_cost)
                cleaned.append((order_id, user_id, product, category, amount, margin, order_ts))

        with conn.cursor() as cur:
            if cleaned:
                psycopg2.extras.execute_values(
                    cur,
                    """
                    INSERT INTO silver.orders_cleaned
                        (order_id, user_id, product, category, amount, margin, order_ts)
                    VALUES %s
                    ON CONFLICT (order_id) DO UPDATE SET
                        category   = EXCLUDED.category,
                        amount     = EXCLUDED.amount,
                        margin     = EXCLUDED.margin,
                        cleaned_at = NOW()
                    """,
                    cleaned,
                )
            if rejected:
                psycopg2.extras.execute_values(
                    cur,
                    """
                    INSERT INTO silver.orders_rejected
                        (order_id, user_id, product, amount, order_ts, rejection_reason)
                    VALUES %s
                    ON CONFLICT (order_id, rejection_reason) DO NOTHING
                    """,
                    rejected,
                )

    logging.info(
        "Silver ETL for %s: %d row(s) cleaned, %d row(s) rejected.",
        ds, len(cleaned), len(rejected),
    )


def load_gold_daily_summary(ds: str, **_context) -> None:
    """
    TRANSFORM + LOAD: aggregate silver.orders_cleaned (the VALIDATED data
    -- not raw bronze) for `ds`, grouped by product, into
    gold.daily_sales_summary. This is the entire point of having a silver
    layer: the daily report is guaranteed to be built on data that's
    already passed validation, not whatever bronze happened to receive.
    """
    with psycopg2.connect(**PG_CONFIG) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    product,
                    category,
                    COUNT(*)      AS total_orders,
                    SUM(amount)   AS total_sales,
                    AVG(amount)   AS avg_order_value,
                    SUM(margin)   AS total_margin
                FROM silver.orders_cleaned
                WHERE order_ts::date = %s
                GROUP BY product, category
                """,
                (ds,),
            )
            rows = cur.fetchall()

        if not rows:
            logging.info("No cleaned silver orders for %s -- nothing to aggregate.", ds)
            return

        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO gold.daily_sales_summary
                    (summary_date, product, category, total_orders,
                     total_sales, avg_order_value, total_margin)
                VALUES %s
                ON CONFLICT (summary_date, product) DO UPDATE SET
                    category         = EXCLUDED.category,
                    total_orders     = EXCLUDED.total_orders,
                    total_sales      = EXCLUDED.total_sales,
                    avg_order_value  = EXCLUDED.avg_order_value,
                    total_margin     = EXCLUDED.total_margin
                """,
                [(ds, product, category, total_orders, total_sales, avg_order_value, total_margin)
                 for product, category, total_orders, total_sales, avg_order_value, total_margin in rows],
            )

    logging.info("Aggregated %d product(s) into gold.daily_sales_summary for %s.", len(rows), ds)


def log_daily_summary(ds: str, **_context) -> None:
    """
    Reads back gold.daily_sales_summary (plus a quick rejected-row count
    from silver.orders_rejected) for `ds` and logs a human-readable
    report -- our stand-in for "send a report." A real pipeline might
    instead post this to Slack, email it, or write it to a BI tool;
    logging it keeps this project dependency-free while showing the exact
    same pattern (a task that runs after the real work is done, purely to
    report on it).
    """
    with psycopg2.connect(**PG_CONFIG) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT product, category, total_orders, total_sales, total_margin
                FROM gold.daily_sales_summary
                WHERE summary_date = %s
                ORDER BY total_sales DESC
                """,
                (ds,),
            )
            rows = cur.fetchall()

            cur.execute(
                "SELECT COUNT(*) FROM silver.orders_rejected WHERE order_ts::date = %s",
                (ds,),
            )
            rejected_count = cur.fetchone()[0]

    if not rows:
        logging.info("Daily summary for %s: no data.", ds)
        return

    grand_total_sales = sum(r[3] for r in rows)
    grand_total_margin = sum(r[4] for r in rows)
    lines = [
        f"Daily sales summary for {ds}",
        f"{'Product':<30}{'Category':<15}{'Orders':>8}{'Sales':>12}{'Margin':>10}",
    ]
    for product, category, total_orders, total_sales, total_margin in rows:
        lines.append(
            f"{product:<30}{category:<15}{total_orders:>8}{total_sales:>12.2f}{total_margin:>10.2f}"
        )
    lines.append(f"{'TOTAL':<30}{'':<15}{'':>8}{grand_total_sales:>12.2f}{grand_total_margin:>10.2f}")
    lines.append(f"Rejected (data quality) rows for {ds}: {rejected_count}")
    logging.info("\n" + "\n".join(lines))


def alert_on_task_failure(context: dict) -> None:
    """
    An `on_failure_callback` runs exactly once per task -- only when that
    task has truly failed (i.e. it already used up every retry in
    `default_args["retries"]`, or it has none). That makes this the right
    place to raise an alert: nothing here fires on the harmless first or
    second failed attempt, only on "this task is not going to succeed on
    its own, a human should know."

    We just log a loud, clearly-marked message. In a real pipeline you'd
    replace the logging.error(...) call with, say, a Slack webhook POST
    or an email via Airflow's own EmailOperator/SmtpNotifier -- the
    surrounding retry/callback wiring would stay identical.
    """
    ti = context["task_instance"]
    logging.error(
        "\n"
        + "=" * 60
        + "\n🚨 PIPELINE FAILURE ALERT 🚨\n"
        + f"DAG:   {ti.dag_id}\n"
        + f"Task:  {ti.task_id}\n"
        + f"Run:   {context['ds']}\n"
        + f"Tried: {ti.try_number} time(s), then gave up.\n"
        + f"Error: {context.get('exception')}\n"
        + "(In production this would page/Slack/email someone instead of "
        "just logging.)\n"
        + "=" * 60
    )


# default_args apply to every task in the DAG unless a task overrides them.
default_args = {
    "owner": "pipeline",
    # If a task fails, try it again this many times before giving up...
    "retries": 2,
    # ...waiting this long between attempts, so a brief hiccup (e.g. Postgres
    # still starting up) has a chance to resolve itself instead of failing
    # the whole run immediately.
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": alert_on_task_failure,
}

with DAG(
    dag_id="daily_sales_aggregation",
    description="Daily ETL: bronze.orders_raw -> silver (clean/validate/enrich) -> gold.daily_sales_summary.",
    default_args=default_args,
    # Run once a day. Airflow also understands cron strings ("0 6 * * *")
    # if you wanted a specific time -- "@daily" is shorthand for "0 0 * * *".
    schedule_interval="@daily",
    # The earliest date Airflow will consider running this DAG for.
    start_date=datetime(2026, 9, 1),
    # catchup=False means "don't backfill every day between start_date and
    # today the moment this DAG is turned on" -- without it, Airflow would
    # try to run one DagRun per missed day, which is almost never what you
    # want while you're still building/testing a DAG.
    catchup=False,
    tags=["streaming-pipeline", "medallion", "etl"],
) as dag:
    clean = PythonOperator(
        task_id="extract_and_clean_to_silver",
        python_callable=extract_and_clean_to_silver,
    )

    aggregate = PythonOperator(
        task_id="load_gold_daily_summary",
        python_callable=load_gold_daily_summary,
    )

    summarize = PythonOperator(
        task_id="log_daily_summary",
        python_callable=log_daily_summary,
    )

    # "Extract+clean first; only aggregate if that succeeded; only report
    # if the aggregate succeeded." -- the medallion layers in dependency
    # form.
    clean >> aggregate >> summarize
