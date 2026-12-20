from datetime import datetime, timezone

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_DIR = "/opt/airflow/project"

with DAG(
    dag_id="online_retail_pipeline",
    description="End-to-end ETL pipeline for Online Retail II",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["online-retail", "etl", "pyspark", "clickhouse"],
) as dag:

    run_etl = BashOperator(
        task_id="run_etl",
        bash_command="python -m src.main",
        cwd=PROJECT_DIR,
    )

    validate_parquet = BashOperator(
        task_id="validate_parquet",
        bash_command="python -m src.quality.validate_parquet",
        cwd=PROJECT_DIR,
    )

    validate_lineage = BashOperator(
        task_id="validate_source_lineage",
        bash_command="python -m src.quality.validate_source_lineage",
        cwd=PROJECT_DIR,
    )

    load_star_schema = BashOperator(
        task_id="load_star_schema",
        bash_command="python -m src.loading.load_star_schema",
        cwd=PROJECT_DIR,
    )

    create_marts = BashOperator(
        task_id="create_marts",
        bash_command="python -m src.loading.create_marts",
        cwd=PROJECT_DIR,
    )

    (
        run_etl
        >> validate_parquet
        >> validate_lineage
        >> load_star_schema
        >> create_marts
    )
