import json
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
# from airflow.providers.apache.kafka.operators.kafka import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.models.dagrun import DagRun
from airflow.utils.state import DagRunState
from airflow.sensors.python import PythonSensor

KAFKA_CONN_ID = "kafka_default"
TOPIC_NAME = "oanda_stream"

def check_etl_queue():
    res = len(DagRun.find(dag_id="oanda_incremental_etl_dag", state=DagRunState.QUEUED))
    if res: 
        logging.info(f"Найдено запусков в очереди: {res}")
    return res == 0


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

    # 2. Проверка, нет ли уже в статусе scheduled etl-dag-а
    wait_etl_dag = PythonSensor(
        task_id="wait_etl_dag",
        python_callable=check_etl_queue,
        poke_interval=10,
        mode="reschedule",
    )

    # 3. Вычитывание микро-батча силами Airflow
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

    # 4. Реактивный запуск основного ETL-DAG
    trigger_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="oanda_incremental_etl_dag",
        wait_for_completion=False,
    )

    wait_for_kafka_stream >> wait_etl_dag >> consume_microbatch >> trigger_etl_dag 
