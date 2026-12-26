import json
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
# from airflow.providers.apache.kafka.operators.kafka import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

KAFKA_CONN_ID = "kafka_default"
TOPIC_NAME = "oanda_stream"



with DAG(
    dag_id="oanda_kafka_watcher_dag",
    start_date=datetime(2026, 10, 1),
    schedule_interval="@continuous",  # или запуск по расписанию / вручную
    max_active_runs=1,
    catchup=False,
    tags=["kafka"],
) as dag:

    # 1. Асинхронный сенсор ожидания сообщений в Kafka
    wait_for_kafka_stream = AwaitMessageSensor(
        task_id="wait_for_kafka_stream",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="oanda_kafka_callbacks.check_kafka_message",  # путь к функции
        poll_timeout=5,
        poll_interval=10,
        # deferrable=True,  # ОБЯЗАТЕЛЬНО: работает через airflow-triggerer!
    )

    # 2. Вычитывание микро-батча силами Airflow
    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="oanda_kafka_callbacks.process_consumed_batch",
        commit_cadence="end_of_operator",  # ОБЯЗАТЕЛЬНО по заданию
        max_messages=25000,
        max_batch_size=25000,
        poll_timeout=10,
    )

    # 3. Реактивный запуск основного ETL-DAG в режиме deferrable
    trigger_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="oanda_incremental_etl_dag",
        wait_for_completion=True,
        poke_interval=10,
        deferrable=True,  # ОБЯЗАТЕЛЬНО: не занимает слот воркера во время ожидания ETL!
    )

    wait_for_kafka_stream >> consume_microbatch >> trigger_etl_dag