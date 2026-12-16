
#!/bin/bash
set -euo pipefail

# Настройки Airflow
AIRFLOW_URL="http://localhost:8080/api/v1"
AIRFLOW_USER="airflow"
AIRFLOW_PASSWORD="airflow"

# Настройки ClickHouse
CLICKHOUSE_HOST="clickhouse-single-node"
CLICKHOUSE_PORT=8123
CLICKHOUSE_USER="admin"
CLICKHOUSE_PASSWORD="admin"
CLICKHOUSE_SCHEMA=""

# Настройки Kafka
KAFKA_CONFIG='{"bootstrap.servers":"kafka:9092","group.id":"airflow_kafka_watcher_group","security.protocol":"PLAINTEXT","auto.offset.reset":"earliest"}'

echo "======================================"
echo " Настройка подключений Apache Airflow"
echo "======================================"

# Проверка доступности Airflow API
echo "Проверка подключения к Airflow..."

HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" \
    -u "$AIRFLOW_USER:$AIRFLOW_PASSWORD" \
    "$AIRFLOW_URL/connections")

if [ "$HTTP_CODE" != "200" ]; then
    echo "Ошибка: Airflow API недоступен. HTTP-код: $HTTP_CODE"
    exit 1
fi

echo "Авторизация успешна."

# Создание или обновление подключения
save_connection() {
    local CONNECTION_ID="$1"
    local JSON_BODY="$2"
    local HTTP_CODE

    HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" \
        -u "$AIRFLOW_USER:$AIRFLOW_PASSWORD" \
        "$AIRFLOW_URL/connections/$CONNECTION_ID")

    if [ "$HTTP_CODE" = "200" ]; then
        HTTP_CODE=$(curl -s -o /tmp/airflow_connection_response.json -w "%{http_code}" \
            -u "$AIRFLOW_USER:$AIRFLOW_PASSWORD" \
            -H "Content-Type: application/json" \
            -X PATCH \
            -d "$JSON_BODY" \
            "$AIRFLOW_URL/connections/$CONNECTION_ID")
    else
        HTTP_CODE=$(curl -s -o /tmp/airflow_connection_response.json -w "%{http_code}" \
            -u "$AIRFLOW_USER:$AIRFLOW_PASSWORD" \
            -H "Content-Type: application/json" \
            -X POST \
            -d "$JSON_BODY" \
            "$AIRFLOW_URL/connections")
    fi

    if [[ "$HTTP_CODE" =~ ^2[0-9][0-9]$ ]]; then
        echo "Подключение $CONNECTION_ID успешно настроено."
    else
        echo "Ошибка настройки $CONNECTION_ID. HTTP-код: $HTTP_CODE"
        cat /tmp/airflow_connection_response.json
        exit 1
    fi
}

# Формирование подключения ClickHouse
CLICKHOUSE_JSON=$(jq -n \
    --arg id "click_test" \
    --arg host "$CLICKHOUSE_HOST" \
    --arg login "$CLICKHOUSE_USER" \
    --arg password "$CLICKHOUSE_PASSWORD" \
    --arg schema "$CLICKHOUSE_SCHEMA" \
    --argjson port "$CLICKHOUSE_PORT" \
    '{
        connection_id: $id,
        conn_type: "clickhouse",
        host: $host,
        schema: $schema,
        login: $login,
        password: $password,
        port: $port,
        extra: "{}"
    }')

echo "Настройка ClickHouse..."
save_connection "click_test" "$CLICKHOUSE_JSON"

# Формирование подключения Kafka
KAFKA_JSON=$(jq -n \
    --arg extra "$KAFKA_CONFIG" \
    '{
        connection_id: "kafka_default",
        conn_type: "kafka",
        description: "",
        extra: $extra
    }')

echo "Настройка Kafka..."
save_connection "kafka_default" "$KAFKA_JSON"

echo "======================================"
echo " Настройка подключений завершена!"
echo "======================================"
