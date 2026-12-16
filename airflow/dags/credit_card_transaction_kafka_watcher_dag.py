import logging
from datetime import datetime
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor

KAFKA_CONN_ID = "kafka_default"
TOPIC_NAME = "credit_card_transaction_stream"

ETL_DAG_ID = "credit_card_transaction_incremental_etl_dag"

def any_message_exists(message):
    logging.info("В Kafka обнаружено новое сообщение.")
    return True

with DAG(
    dag_id="credit_card_transaction_watcher_dag",
    start_date=datetime(2026, 1, 1),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["kafka", "credit_card_transaction", "watcher"]
) as dag:
    # 1. Ждем появления хотя бы одного нового (незакоммиченного) сообщения
    wait_for_signal = AwaitMessageSensor(
        task_id="wait_for_signal",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="credit_card_transaction_kafka_watcher_dag.any_message_exists",
        commit_offset=False,
        poll_timeout=5,
        poll_interval=10,
    )

    # 2. Вычитываем и коммитим всю остальную пачку до конца топика,
    # чтобы не запускать целевой DAG на каждое сообщение в пачке
    drain_queue = ConsumeFromTopicOperator(
        task_id="drain_message_batch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        commit_cadence="end_of_operator",
        max_messages=10000,       # Максимум сообщений за один проход (подберите под ваш объем)
        max_batch_size=10000,       
        poll_timeout=10,         # Сколько секунд ждать новых сообщений перед завершением задачи
    )

    # 3. Запускаем целевой расчет один раз на всю пачку
    trigger_etl = TriggerDagRunOperator(
        task_id="run_target_etl",
        trigger_dag_id=ETL_DAG_ID,
        wait_for_completion=True,
        deferrable=True,
        poke_interval=10,
    )

    wait_for_signal >> drain_queue >> trigger_etl


