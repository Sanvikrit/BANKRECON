"""from __future__ import annotations

from datetime import datetime
from pathlib import Path
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator


def run_bankrecon_pipeline() -> None:
    project_root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(project_root))

    from main import main  # local import after sys.path change

    main()


with DAG(
    dag_id="bankrecon_pipeline",
    description="Run the BankRecon Spark pipeline from main.py",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["bankrecon", "spark"],
) as dag:
    run_pipeline = PythonOperator(
        task_id="run_bankrecon_pipeline",
        python_callable=run_bankrecon_pipeline,
    )

    run_pipeline"""
