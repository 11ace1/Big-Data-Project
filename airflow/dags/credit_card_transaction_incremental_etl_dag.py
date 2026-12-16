import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

CLICKHOUSE_CONN_ID = "click_test"

def on_failure_alert(context):
    """Вызывается один раз, когда у таска исчерпаны все retries."""
    ti = context["task_instance"]
    logging.error(
        f"[ALERT] Task '{ti.task_id}' в DAG '{ti.dag_id}' "
        f"окончательно упал (run_id={context['run_id']})."
    )
    # В реальном проекте здесь был бы вызов send_email() или вебхука в Telegram/Slack
default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 10, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=15),
}

with DAG(
    dag_id="credit_card_transaction_incremental_etl_dag",
    default_args=default_args,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["clickhouse", "credit_card_transaction", "lab8"],
) as dag:

    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            SELECT count()
            FROM staging.credit_card_transaction_raw
            WHERE record_inserted_at > ( SELECT greatest(
                (SELECT max(raw_record_inserted_at) FROM storage.credit_card_transaction_clean),
                (SELECT max(raw_record_inserted_at) FROM staging.credit_card_transaction_errors))
            )
        """,
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 10,
        soft_fail=True,
        do_xcom_push=True # Включено по умолчанию, но можно указать явно
    )

    @task_group(group_id="load_group")
    def load_group():

        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql="""
                SELECT max(record_inserted_at) as max_raw_inserted_at
                FROM staging.credit_card_transaction_raw
                WHERE record_inserted_at > (
                    SELECT greatest(
                        (SELECT max(raw_record_inserted_at) FROM storage.credit_card_transaction_clean),
                        (SELECT max(raw_record_inserted_at) FROM staging.credit_card_transaction_errors)
                    )
                )
            """,
            do_xcom_push=True
        )

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            
            ti = kwargs['ti']

            # Извлекаем значение из XCom (SQLExecuteQueryOperator возвращает список списков/кортежей)
            xcom_result = ti.xcom_pull(task_ids='load_group.get_max_raw_inserted_at')
            
            # Парсим значение (обрабатываем возможные форматы вывода оператора)
            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                max_raw_time_raw = xcom_result[0][0] if isinstance(xcom_result[0], (list, tuple)) else xcom_result[0]
            else:
                max_raw_time_raw = xcom_result

            # Конвертируем в datetime, если пришла строка
            if isinstance(max_raw_time_raw, str):
                max_raw_time = datetime.strptime(max_raw_time_raw, '%Y-%m-%d %H:%M:%S')
            else:
                max_raw_time = max_raw_time_raw
                
            max_target_time = hook.get_first(
                "SELECT max(raw_record_inserted_at) FROM storage.credit_card_transaction_clean"
            )[0]

            rows_before = hook.get_first("SELECT count() FROM storage.credit_card_transaction_clean")[0]

            param1 = max_target_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            param2 = max_raw_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

            insert_sql = f"""
                    INSERT INTO storage.credit_card_transaction_clean
                    (
                        trans_date_trans_time,
                        cc_num,
                        merchant,
                        category,
                        amt,
                        first,
                        last,
                        gender,
                        street,
                        city,
                        state,
                        zip,
                        lat,
                        long,
                        city_pop,
                        job,
                        dob,
                        trans_num,
                        unix_time,
                        is_fraud,
                        merch_lat,
                        merch_long,
                        merch_zipcode,
                        raw_record_inserted_at
                    )
                    SELECT
                        trans_date_trans_time,
                        cc_num,
                        merchant,
                        category,
                        amt,
                        first,
                        last,
                        gender,
                        street,
                        city,
                        state,
                        zip,
                        lat,
                        long,
                        city_pop,
                        job,
                        dob,
                        trans_num,
                        unix_time,
                        is_fraud,
                        merch_lat,
                        merch_long,
                        merch_zipcode,
                        '{param2}' as raw_record_inserted_at
                    FROM staging.credit_card_transaction_valid_view(
                        inserted_at_start = '{param1}',
                        inserted_at_end = '{param2}'
                    )
                """
            hook.run(insert_sql)

            rows_after = hook.get_first("SELECT count() FROM storage.credit_card_transaction_clean")[0]
            inserted_rows = rows_after - rows_before
            logging.info(f"Вставлено валидных записей: {inserted_rows}")
            return inserted_rows

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            
            ti = kwargs['ti']
            
            # Извлекаем значение из XCom (SQLExecuteQueryOperator возвращает список списков/кортежей)
            xcom_result = ti.xcom_pull(task_ids='load_group.get_max_raw_inserted_at')
            
            # Парсим значение (обрабатываем возможные форматы вывода оператора)
            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                max_raw_time_raw = xcom_result[0][0] if isinstance(xcom_result[0], (list, tuple)) else xcom_result[0]
            else:
                max_raw_time_raw = xcom_result

            # Конвертируем в datetime, если пришла строка
            if isinstance(max_raw_time_raw, str):
                max_raw_time = datetime.strptime(max_raw_time_raw, '%Y-%m-%d %H:%M:%S')
            else:
                max_raw_time = max_raw_time_raw
                
            max_target_time = hook.get_first(
                "SELECT max(raw_record_inserted_at) FROM staging.credit_card_transaction_errors"
            )[0]
            max_target_time = max_target_time or datetime(1970, 1, 1)

            rows_before = hook.get_first(
                "SELECT count() FROM staging.credit_card_transaction_errors"
            )[0]

            param1 = max_target_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            param2 = max_raw_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

            insert_sql = f"""
                INSERT INTO staging.credit_card_transaction_errors
                (
                    `Unnamed: 0`,
                    trans_date_trans_time,
                    cc_num,
                    merchant,
                    category,
                    amt,
                    first,
                    last,
                    gender,
                    street,
                    city,
                    state,
                    zip,
                    lat,
                    long,
                    city_pop,
                    job,
                    dob,
                    trans_num,
                    unix_time,
                    merch_lat,
                    merch_long,
                    is_fraud,
                    merch_zipcode,
                    _topic,
                    _partition,
                    _offset,
                    _error,
                    _raw_message,
                    raw_record_inserted_at,
                    error_reason
                )
                SELECT
                    `Unnamed: 0`,
                    trans_date_trans_time,
                    cc_num,
                    merchant,
                    category,
                    amt,
                    first,
                    last,
                    gender,
                    street,
                    city,
                    state,
                    zip,
                    lat,
                    long,
                    city_pop,
                    job,
                    dob,
                    trans_num,
                    unix_time,
                    merch_lat,
                    merch_long,
                    is_fraud,
                    merch_zipcode,
                    _topic,
                    _partition,
                    _offset,
                    _error,
                    _raw_message,
                    '{param2}' as raw_record_inserted_at,
                    error_reason
                FROM staging.credit_card_transaction_errors_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """
            hook.run(insert_sql)

            rows_after = hook.get_first(
                "SELECT count() FROM staging.credit_card_transaction_errors"
            )[0]
            inserted_errors = rows_after - rows_before
            logging.info(f"Вставлено ошибочных записей: {inserted_errors}")
            return inserted_errors

        valid = load_valid_data()
        errors = load_error_data()
        
        get_max_raw_inserted_at >> valid
        get_max_raw_inserted_at >> errors
            
        return {"valid": valid, "errors": errors, "max_raw_inserted_at": get_max_raw_inserted_at}
    
    # --- 3. Проверка итогов через XCom ---
    @task(task_id="check_results")
    def get_check_results(valid_rows: int, error_rows: int) -> dict:
        summary = {"inserted_rows": valid_rows, "inserted_errors": error_rows, "total_rows": valid_rows + error_rows,}
        logging.info(f"Итог загрузки: {summary}")
        if summary["total_rows"] == 0:
            logging.warning("Новых записей для загрузки нет.")

        return summary

    # --- 4. Уведомление ---
    @task(task_id="notify")
    def do_notify(summary: dict):
        if summary["inserted_rows"] == 0 and summary["inserted_errors"] == 0:
            logging.warning("За этот запуск новых данных не было (inserted=0). Это нормально при повторном запуске.")
        else:
            logging.info(f"Загрузка завершена успешно: {summary}")

    # 1. Объявляем таски и передаем XCom-данные
    load_result = load_group()
    check_task = get_check_results(load_result["valid"], load_result["errors"])
    notify_task = do_notify(check_task)

    # 2. Явно прописываем всю цепочку
    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["valid"] >> check_task >> notify_task
    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["errors"] >> check_task >> notify_task