import csv
import json
import time
import os
from decimal import Decimal, InvalidOperation
from kafka import KafkaProducer


CSV_FILE = "credit_card_transaction.csv"
OFFSET_FILE = "producer_offset.txt"
# Настройки Kafka
BOOTSTRAP_SERVERS = "localhost:9094"
TOPIC = "credit_card_transaction_stream"

CNT_MESSAGES = 100

# Интервал между отправками сообщений (секунды)
SEND_INTERVAL = 0

# Количество сообщений для вывода статистики
LOG_INTERVAL = 100

# Колонки staging.credit_card_transaction_queue
EXPECTED_COLUMNS = [
    "Unnamed: 0",
    "trans_date_trans_time",
    "cc_num",
    "merchant",
    "category",
    "amt",
    "first",
    "last",
    "gender",
    "street",
    "city",
    "state",
    "zip",
    "lat",
    "long",
    "city_pop",
    "job",
    "dob",
    "trans_num",
    "unix_time",
    "merch_lat",
    "merch_long",
    "is_fraud",
    "merch_zipcode"
]


def create_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks="all",
        retries=5
    )


def prepare_message(row):
    """Оставляет только нужные колонки и заменяет пустые строки на None."""
    message = {}

    for column in EXPECTED_COLUMNS:
        value = row.get(column)

        if value is None or value.strip() == "":
            message[column] = None
        else:
            message[column] = value

    return message


def inject_business_error(message):
    """Создает бизнес-ошибку: отрицательная сумма транзакции."""
    try:
        amount = Decimal(message["amt"])
        message["amt"] = str(-abs(amount))
    except (InvalidOperation, TypeError):
        message["amt"] = "-100.00"

    return message

def get_saved_offset():
    """Читает сохраненный оффсет (номер последней отправленной строки)."""
    if os.path.exists(OFFSET_FILE):
        try:
            with open(OFFSET_FILE, "r") as f:
                return int(f.read().strip())
        except (ValueError, IOError):
            return 0
    return 0

def save_offset(offset):
    """Сохраняет текущий оффсет в файл."""
    with open(OFFSET_FILE, "w") as f:
        f.write(str(offset))

def main():
    csv_path = CSV_FILE

    producer = create_producer()

    sent_count = 0
    business_errors = 0
    broken_json_count = 0
    partition_counts = {}

    # Читаем сохраненный оффсет
    start_row = get_saved_offset()

    try:
        with open(csv_path, "r", encoding="utf-8-sig", newline="") as file:
            reader = csv.DictReader(file)

            # Проверяем наличие всех необходимых колонок
            missing_columns = [
                column for column in EXPECTED_COLUMNS
                if column not in (reader.fieldnames or [])
            ]

            if missing_columns:
                raise ValueError(
                    f"В CSV отсутствуют колонки: {missing_columns}"
                )

            print("Начинаем отправку сообщений в Kafka...")

            current_row = start_row
            for row in reader:
                if CNT_MESSAGES is not None and sent_count >= CNT_MESSAGES:
                    break
                message = prepare_message(row)
                current_row += 1
                row_number = current_row  # Для логики инжекта ошибок используем абсолютный номер строки
                
                # Каждое 25-е сообщение — битый JSON
                if row_number % 25 == 0:
                    payload = b'{"broken_json_payload": 12345'
                    broken_json_count += 1

                # Каждое 10-е сообщение — бизнес-ошибка
                elif row_number % 10 == 0:
                    message = inject_business_error(message)

                    payload = json.dumps(
                        message,
                        ensure_ascii=False
                    ).encode("utf-8")

                    business_errors += 1

                # Обычное сообщение
                else:
                    payload = json.dumps(
                        message,
                        ensure_ascii=False
                    ).encode("utf-8")

                # Отправляем сообщение и получаем подтверждение Kafka
                metadata = producer.send(
                    TOPIC,
                    value=payload
                ).get(timeout=30)

                sent_count += 1

                partition = metadata.partition
                partition_counts[partition] = (
                    partition_counts.get(partition, 0) + 1
                )

                # Сохраняем оффсет после успешной отправки
                save_offset(current_row)

                if row_number % LOG_INTERVAL == 0:
                    print(
                        f"Отправлено: {sent_count}; "
                        f"бизнес-ошибок: {business_errors}; "
                        f"битых JSON: {broken_json_count}"
                    )

                time.sleep(SEND_INTERVAL)

        producer.flush()

        print("\nОтправка завершена.")
        print(f"Всего отправлено: {sent_count}")
        print(f"Бизнес-ошибок: {business_errors}")
        print(f"Битых JSON: {broken_json_count}")

        print("\nРаспределение по партициям:")

        for partition in sorted(partition_counts):
            print(
                f"Партиция {partition}: "
                f"{partition_counts[partition]} сообщений"
            )

    except Exception as error:
        print(f"Ошибка генератора: {error}")

    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
