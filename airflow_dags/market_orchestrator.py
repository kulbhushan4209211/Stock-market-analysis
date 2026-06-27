from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.operators.bash import BashOperator

# 1. Default settings for our tasks
default_args = {
    'owner': 'Kulbhushan',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# 2. Define the core 5-minute orchestration DAG
with DAG(
    dag_id='stock_market_pipeline_orchestrator',
    default_args=default_args,
    description='Triggers local ingestion and executes cloud Databricks processing notebooks',
    schedule_interval='*/5 * * * *', # Executes exactly every 5 minutes
    catchup=False
) as dag:

    # Task 1: Execute your local Python script to pull live Finnhub data and stream to Kafka
    # This runs right inside your local machine workspace environment
    run_kafka_producer = BashOperator(
        task_id='ingest_finnhub_to_kafka',
        bash_command='python /opt/airflow/workspace/kafka_producer/producer.py'
    )

    # Task 2: Trigger the S3 Uploader to flush those specific messages directly to S3
    flush_to_s3 = BashOperator(
        task_id='flush_kafka_to_aws_s3',
        bash_command='python /opt/airflow/workspace/kafka_producer/s3_uploader.py --run-once'
    )

    # Task 3: Remote invoke your Databricks cluster to run the Medallion notebook
    # This configuration tells the cloud instance exactly what workspace to execute
    run_databricks_medallion = DatabricksSubmitRunOperator(
        task_id='run_cloud_medallion_processing',
        databricks_conn_id='databricks_default', # We will configure this connection string next
        tasks=[
            {
                "task_key": "run_medallion_pipeline",
                "notebook_task": {
                    "notebook_path": '/Workspace/Users/brucewaynekt420@gmail.com/stock market analysis'
                }
            }
        ]
    )
    # Define the precise, sequential execution order
    run_kafka_producer >> flush_to_s3 >> run_databricks_medallion

    