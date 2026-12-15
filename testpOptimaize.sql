-- проекция projection_by_card
SELECT
    queryID() AS query_id,
    category,
    is_fraud,
    count() AS transactions_count
FROM storage.credit_card_transaction_clean
GROUP BY
    category,
    is_fraud
ORDER BY
    category,
    is_fraud
SETTINGS use_query_cache = 0, optimize_use_projections = 0, force_optimize_projection = 0;

SELECT
    query_duration_ms,
    read_rows,
    formatReadableSize(read_bytes) AS read_bytes,
    formatReadableSize(memory_usage) AS memory_usage
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query_id = '3eb10474-3471-47a2-a243-f13ed5a0e7e4'
ORDER BY event_time DESC
LIMIT 1;

SELECT
    queryID() AS query_id,
    category,
    is_fraud,
    count() AS transactions_count
FROM storage.credit_card_transaction_clean
GROUP BY
    category,
    is_fraud
ORDER BY
    category,
    is_fraud
SETTINGS use_query_cache = 0, optimize_use_projections = 1, force_optimize_projection = 1;

SELECT
    query_duration_ms,
    read_rows,
    formatReadableSize(read_bytes) AS read_bytes,
    formatReadableSize(memory_usage) AS memory_usage
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query_id = 'd8ff1958-378c-4687-8f09-0ef5018f5ab9'
ORDER BY event_time DESC
LIMIT 1;


-- skip index
EXPLAIN indexes = 1
SELECT
    count()
FROM storage.credit_card_transaction_clean
WHERE raw_record_inserted_at >= toDateTime64('2026-12-14 23:50:00', 3, 'Europe/Moscow')
  AND raw_record_inserted_at < toDateTime64('2026-12-15 00:00:00', 3, 'Europe/Moscow')
SETTINGS
    use_query_cache = 0,
    optimize_use_projections = 0,
    use_skip_indexes = 1,
    force_data_skipping_indices = 'idx_raw_record_inserted_at';

EXPLAIN indexes = 1
SELECT
    count()
FROM storage.credit_card_transaction_clean
WHERE trans_num = 'd51dc2a26160f1425df51982c6d05257'
SETTINGS
    use_query_cache = 0,
    optimize_use_projections = 0,
    use_skip_indexes = 1,
    force_data_skipping_indices = 'idx_trans_num';

SELECT '1_raw_from_kafka' AS layer, count() AS rows_cnt FROM staging.credit_card_transaction_raw 
UNION ALL
SELECT '2_cleaned_valid' AS layer, count() AS rows_cnt from storage.credit_card_transaction_clean 
UNION ALL
SELECT '3_rejected_errors' AS layer, count() AS rows_cnt FROM staging.credit_card_transaction_errors;

SELECT
    transaction_date,
    state,
    category,
    transaction_count,
    total_amount,
    average_amount,
    min_amount,
    max_amount,
    unique_cards,
    amount_p95
FROM data_marts.credit_card_transaction_mart_view
ORDER BY transaction_date DESC, total_amount DESC
LIMIT 10;

SELECT
    transaction_date,
    state,
    category,
    transaction_count,
    fraud_count,
    normal_count,
    fraud_amount,
    normal_amount,
    fraud_average_amount,
    normal_average_amount,
    fraud_percentage
FROM data_marts.credit_card_fraud_mart_view
ORDER BY fraud_percentage DESC, fraud_amount DESC
LIMIT 10;
