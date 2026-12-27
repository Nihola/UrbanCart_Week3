"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report.

[wait_for_sales, create_tables] >> load_sales >> check_quality >> build_daily_summary >> write_report
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, Variable, task

TIMEZONE = "Asia/Tashkent"


# ---------------------------------------------------------------- helpers (called only inside tasks)
def get_business_date(logical_date):
    """The run of 6 December 06:00 loads business day 5 December."""
    return pendulum.instance(logical_date).in_timezone(TIMEZONE).date() - timedelta(days=1)


def landing_dir() -> str:
    return Variable.get("urbancart_landing_dir", default="/opt/airflow/data/landing")


def open_connection():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="urbancart_dw").get_conn()


def enough_files_arrived(logical_date, **_) -> bool:
    from urbancart import files

    min_share = float(Variable.get("urbancart_min_store_share", default="0.8"))
    return files.sales_ready(landing_dir(), get_business_date(logical_date), min_share)


# ---------------------------------------------------------------- the DAG
with DAG(
    dag_id="urbancart_daily",
    description="Load the POS sales of every store, check them and publish the daily figures",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 2, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 12, 15, 6, tz=TIMEZONE),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-team",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["urbancart"],
) as dag:

    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=enough_files_arrived,
        mode="reschedule",
        poke_interval=10 * 60,
        timeout=3 * 60 * 60,
    )

    @task(task_id="create_tables")
    def create_tables_task():
        from contextlib import closing

        from urbancart import warehouse

        with closing(open_connection()) as conn:
            warehouse.create_tables(conn)

    @task(task_id="load_sales")
    def load_sales_task(logical_date=None):
        from contextlib import closing

        from urbancart import files, transform, warehouse

        day = get_business_date(logical_date)
        landing = landing_dir()
        expected = files.expected_stores(landing, day)
        catalog = transform.load_catalog(landing)
        batches = {
            store_id: transform.read_sales_file(path, day, catalog)
            for store_id, path in files.list_sales_files(landing, day).items()
            if store_id in expected
        }
        with closing(open_connection()) as conn:
            warehouse.load_sales(conn, day, batches)
        return {
            "business_date": day.isoformat(),
            "stores": len(batches),
            "rows_loaded": sum(len(batch.rows) for batch in batches.values()),
        }

    @task(task_id="check_quality")
    def check_quality_task(logical_date=None):
        from contextlib import closing

        from airflow.exceptions import AirflowFailException
        from urbancart import warehouse

        day = get_business_date(logical_date)
        max_reject_rate = float(Variable.get("urbancart_max_reject_rate", default="0.05"))
        with closing(open_connection()) as conn:
            problems = warehouse.check_quality(conn, day, max_reject_rate)
        if problems:
            raise AirflowFailException(f"Quality check failed for {day}: {', '.join(problems)}")

    @task(task_id="build_daily_summary")
    def build_daily_summary_task(logical_date=None):
        from contextlib import closing

        from urbancart import warehouse

        with closing(open_connection()) as conn:
            warehouse.build_daily_summary(conn, get_business_date(logical_date))

    @task(task_id="write_report")
    def write_report_task(logical_date=None):
        import json
        from contextlib import closing
        from pathlib import Path

        from urbancart import files, report

        day = get_business_date(logical_date)
        landing = landing_dir()
        with closing(open_connection()) as conn:
            content = report.build_report(
                conn, day, files.expected_stores(landing, day), files.list_sales_files(landing, day)
            )
        reports_dir = Path(Variable.get("urbancart_reports_dir", default="/opt/airflow/reports"))
        reports_dir.mkdir(parents=True, exist_ok=True)
        (reports_dir / f"{day.isoformat()}.json").write_text(json.dumps(content, indent=2), encoding="utf-8")

    (
        [wait_for_sales, create_tables_task()]
        >> load_sales_task()
        >> check_quality_task()
        >> build_daily_summary_task()
        >> write_report_task()
    )
