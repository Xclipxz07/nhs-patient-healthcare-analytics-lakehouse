"""
Project 1 (NHS Healthcare Variant) - Airflow Pipeline DAG
----------------------------------------------------------
Automates nightly NHS patient analytics pipeline runs at 2:00 AM UTC
"""

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
    HAS_AIRFLOW = True
except ImportError:
    HAS_AIRFLOW = False


default_args = {
    "owner": "nhs_data_engineering_team",
    "depends_on_past": False,
    "email_on_failure": True,
    "email": ["alerts@nhs.net"],
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


if HAS_AIRFLOW:
    dag = DAG(
        dag_id="nhs_nightly_patient_analytics_pipeline",
        default_args=default_args,
        description="Nightly ETL pipeline for NHS Patient Waiting Times & Bed Analytics",
        schedule_interval="0 2 * * *",  # 2:00 AM UTC nightly
        start_date=datetime(2026, 1, 1),
        catchup=False,
        tags=["nhs", "healthcare", "anonymization", "emr", "parquet"],
    )

    generate_nhs_data_task = BashOperator(
        task_id="generate_nhs_raw_data",
        bash_command="python3 /Users/prabhat/Documents/practice/project1_nhs_patient_analytics/data_generator/generate_nhs_data.py",
        dag=dag,
    )

    run_nhs_etl_processor_task = BashOperator(
        task_id="run_nhs_etl_processor",
        bash_command="python3 /Users/prabhat/Documents/practice/project1_nhs_patient_analytics/src/etl_processor.py",
        dag=dag,
    )

    pipeline_success_task = BashOperator(
        task_id="nhs_pipeline_completion_notification",
        bash_command="echo '🎉 NHS Nightly Patient Analytics Pipeline Executed Successfully!'",
        dag=dag,
    )

    generate_nhs_data_task >> run_nhs_etl_processor_task >> pipeline_success_task
