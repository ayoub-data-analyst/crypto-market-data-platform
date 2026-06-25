from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="crypto_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["crypto", "etl"],
) as dag:

    bronze = BashOperator(
        task_id="bronze_ingestion",
        bash_command="""
        cd /opt/airflow/project &&
        python -m bronze.ingestion.ingest
        """
    )

    silver = BashOperator(
        task_id="silver_layer",
        bash_command="""
        cd /opt/airflow/project &&
        python -m silver.save_silver
        """
    )

    gold = BashOperator(
        task_id="gold_layer",
        bash_command="""
        cd /opt/airflow/project &&
        python -m gold.build_gold
        """
    )

    snowflake = BashOperator(
        task_id="load_snowflake",
        bash_command="""
        cd /opt/airflow/project &&
        python -m snowflake.load_data
        """
    )

    bronze >> silver >> gold >> snowflake