"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report.

Tasks:   [wait_for_sales, create_tables] >> load_sales >> check_quality >> build_daily_summary >> write_report
"""
from __future__ import annotations

import datetime as dt

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, Variable, task

TZ = "Asia/Tashkent"
CONN_ID = "urbancart_dw"


def _business_date(logical_date) -> dt.date:
    """The run of 6 December 06:00 loads business day 5 December."""
    return logical_date.astimezone(pendulum.timezone(TZ)).date() - dt.timedelta(days=1)


def _landing_dir() -> str:
    return Variable.get("urbancart_landing_dir", default="/opt/airflow/data/landing")


def _connect():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=CONN_ID).get_conn()


def _sales_ready(**context) -> bool:
    from urbancart import files

    min_share = float(Variable.get("urbancart_min_store_share", default="0.8"))
    return files.sales_ready(_landing_dir(), _business_date(context["logical_date"]), min_share)


with DAG(
    dag_id="urbancart_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 2, tz=TZ),
    end_date=pendulum.datetime(2026, 12, 15, 6, tz=TZ),
    catchup=True,
    max_active_runs=1,
    default_args={"owner": "data-team", "retries": 2, "retry_delay": dt.timedelta(minutes=5)},
    tags=["urbancart"],
) as dag:

    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=_sales_ready,
        mode="reschedule",          # free the worker slot between checks
        poke_interval=10 * 60,
        timeout=3 * 60 * 60,
    )

    @task(task_id="create_tables")
    def create_tables_task():
        from urbancart import warehouse

        conn = _connect()
        try:
            warehouse.create_tables(conn)
        finally:
            conn.close()

    @task(task_id="load_sales")
    def load_sales_task(**context):
        from urbancart import files, transform, warehouse

        business_date = _business_date(context["logical_date"])
        landing_dir = _landing_dir()
        expected = files.expected_stores(landing_dir, business_date)
        found = files.list_sales_files(landing_dir, business_date)
        catalog = transform.load_catalog(landing_dir)
        batches = {
            store_id: transform.read_sales_file(path, business_date, catalog)
            for store_id, path in found.items()
            if store_id in expected
        }

        conn = _connect()
        try:
            warehouse.load_sales(conn, business_date, batches)
        finally:
            conn.close()

        # only a small summary goes to XCom
        return {
            "business_date": business_date.isoformat(),
            "stores": len(batches),
            "rows_loaded": sum(len(batch.rows) for batch in batches.values()),
        }

    @task(task_id="check_quality")
    def check_quality_task(**context):
        from urbancart import warehouse

        business_date = _business_date(context["logical_date"])
        max_rate = float(Variable.get("urbancart_max_reject_rate", default="0.05"))
        conn = _connect()
        try:
            problems = warehouse.check_quality(conn, business_date, max_rate)
        finally:
            conn.close()
        if problems:
            # fail at once, without retries: bad data does not fix itself
            raise AirflowFailException(f"Quality gate failed for {business_date}: {problems}")

    @task(task_id="build_daily_summary")
    def build_daily_summary_task(**context):
        from urbancart import warehouse

        conn = _connect()
        try:
            warehouse.build_daily_summary(conn, _business_date(context["logical_date"]))
        finally:
            conn.close()

    @task(task_id="write_report")
    def write_report_task(**context):
        import json
        from pathlib import Path

        from urbancart import files, report

        business_date = _business_date(context["logical_date"])
        landing_dir = _landing_dir()
        expected = files.expected_stores(landing_dir, business_date)
        found = files.list_sales_files(landing_dir, business_date)
        conn = _connect()
        try:
            result = report.build_report(conn, business_date, expected, found)
        finally:
            conn.close()

        reports_dir = Path(Variable.get("urbancart_reports_dir", default="/opt/airflow/reports"))
        reports_dir.mkdir(parents=True, exist_ok=True)
        path = reports_dir / f"{business_date.isoformat()}.json"
        path.write_text(json.dumps(result, indent=2), encoding="utf-8")

    load = load_sales_task()
    [wait_for_sales, create_tables_task()] >> load
    load >> check_quality_task() >> build_daily_summary_task() >> write_report_task()
