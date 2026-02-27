from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys, os

sys.path.insert(0, "/opt/airflow")  # so Airflow can find our scraper module
from scraper.scraper import run_pipeline

default_args = {
    "owner":            "autoapply",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="scrape_jobs",
    description="Scrape Remotive jobs → GCS → BigQuery every 6 hours",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="0 */6 * * *",   # every 6 hours
    catchup=False,
    tags=["phase1", "scraping"],
) as dag:

    scrape_software = PythonOperator(
        task_id="scrape_software_dev",
        python_callable=run_pipeline,
        op_kwargs={"category": "software-dev", "limit": 100},
    )

    scrape_data = PythonOperator(
        task_id="scrape_data_science",
        python_callable=run_pipeline,
        op_kwargs={"category": "data", "limit": 100},
    )

    scrape_devops = PythonOperator(
        task_id="scrape_devops",
        python_callable=run_pipeline,
        op_kwargs={"category": "devops-sysadmin", "limit": 50},
    )

    # Run all three scrapes in parallel
    [scrape_software, scrape_data, scrape_devops]