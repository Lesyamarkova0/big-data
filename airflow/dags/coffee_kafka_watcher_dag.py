import json
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

KAFKA_CONN_ID = "kafka_default"
TOPIC_NAME = "coffee_pod_capsule_stream"

default_args = {
    "owner": "airflow",
    "retries": 1,
}

with DAG(
    dag_id="coffee_kafka_watcher_dag",
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule_interval="@continuous",  # слушает топик без остановки
    max_active_runs=1,
    catchup=False,
    tags=["coffee_pod", "kafka", "deferrable"],
) as dag:

    # 1. Асинхронный сенсор ожидания сообщений в Kafka
    wait_for_kafka_stream = AwaitMessageSensor(
        task_id="wait_for_kafka_stream",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="coffee_kafka_callbacks.check_kafka_message",
        commit_offset=False,
        mode="reschedule",
        poke_interval=10,
        timeout=3600,
    )

    # 2. Вычитывание микро-батча силами Airflow
    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="coffee_kafka_callbacks.process_consumed_batch",
        commit_cadence="end_of_operator",  
        max_messages=10000,
        max_batch_size=1000,
        poll_timeout=1.0,
    )

    # 3. Реактивный запуск основного ETL-DAG в режиме deferrable
    trigger_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="coffee_incremental_etl_dag",
        wait_for_completion=True,
        poke_interval=10,
        deferrable=True,  # не занимает слот воркера, пока ETL работает
    )

    wait_for_kafka_stream >> consume_microbatch >> trigger_etl_dag