from airflow.decorators import dag
from airflow.operators.bash import BashOperator

from datetime import datetime


@dag(
    dag_id="customer_churn_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["bigdata", "spark", "kafka"],
)

def churn_pipeline():

    kafka_producer = BashOperator(
        task_id="kafka_producer",
        bash_command="""
        docker exec spark-master python3 /app/kafka/kafka_producer.py
        """
    )

dag = churn_pipeline()