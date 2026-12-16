CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;


-- создание таблицы слоя staging для принятия потока из kafka
DROP TABLE IF EXISTS staging.credit_card_transaction_queue;

CREATE TABLE staging.credit_card_transaction_queue
(	
	`Unnamed: 0` Nullable(String),
	trans_date_trans_time Nullable(String),
    cc_num Nullable(String),
    merchant Nullable(String),
    category Nullable(String),
    amt Nullable(String),
    first Nullable(String),
    last Nullable(String),
    gender Nullable(String),
    street Nullable(String),
    city Nullable(String),
    state Nullable(String),
    zip Nullable(String),
    lat Nullable(String),
    long Nullable(String),
    city_pop Nullable(String),
    job Nullable(String),
    dob Nullable(String),
    trans_num Nullable(String),
    unix_time Nullable(String),
    merch_lat Nullable(String),
    merch_long Nullable(String),
    is_fraud Nullable(String),
    merch_zipcode Nullable(String)
)
ENGINE = Kafka
SETTINGS
	kafka_broker_list = 'kafka:9092',
	kafka_topic_list = 'credit_card_transaction_stream',
	kafka_group_name = 'clickhouse_credit_card_transaction_group',
	kafka_format = 'JSONEachRow',
	kafka_handle_error_mode = 'stream';


-- создание таблицы для хранения сырых данных
DROP TABLE IF EXISTS staging.credit_card_transaction_raw;

CREATE TABLE staging.credit_card_transaction_raw
(	
	`Unnamed: 0` Nullable(String),
	trans_date_trans_time Nullable(String),
    cc_num Nullable(String),
    merchant Nullable(String),
    category Nullable(String),
    amt Nullable(String),
    first Nullable(String),
    last Nullable(String),
    gender Nullable(String),
    street Nullable(String),
    city Nullable(String),
    state Nullable(String),
    zip Nullable(String),
    lat Nullable(String),
    long Nullable(String),
    city_pop Nullable(String),
    job Nullable(String),
    dob Nullable(String),
    trans_num Nullable(String),
    unix_time Nullable(String),
    merch_lat Nullable(String),
    merch_long Nullable(String),
    is_fraud Nullable(String),
    merch_zipcode Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
	record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
	_topic LowCardinality(String),
	_partition UInt64,
	_offset UInt64,
	_error Nullable(String),
	_raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
-- Автоочистка сырых данных через 30 дней для экономии места
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

--Реактивное представление: автоматически перекладывает поток из Kafka Engine
DROP VIEW IF EXISTS staging.mv_credit_card_transaction_kafka;

CREATE MATERIALIZED VIEW staging.mv_credit_card_transaction_kafka 
TO staging.credit_card_transaction_raw
(	
	`Unnamed: 0` Nullable(String),
	`trans_date_trans_time` Nullable(String),
    `cc_num` Nullable(String),
    `merchant` Nullable(String),
    `category` Nullable(String),
    `amt` Nullable(String),
    `first` Nullable(String),
    `last` Nullable(String),
    `gender` Nullable(String),
    `street` Nullable(String),
    `city` Nullable(String),
    `state` Nullable(String),
    `zip` Nullable(String),
    `lat` Nullable(String),
    `long` Nullable(String),
    `city_pop` Nullable(String),
    `job` Nullable(String),
    `dob` Nullable(String),
    `trans_num` Nullable(String),
    `unix_time` Nullable(String),
    `merch_lat` Nullable(String),
    `merch_long` Nullable(String),
    `is_fraud` Nullable(String),
    `merch_zipcode` Nullable(String),
    `_message_timestamp` Nullable(DateTime64(3, 'Europe/Moscow')),
	`record_inserted_at` DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
	`_topic` LowCardinality(String),
	`_partition` UInt64,
	`_offset` UInt64,
	`_error` Nullable(String),
	`_raw_message` Nullable(String)
)
AS 
SELECT 
	`Unnamed: 0`,
    trans_date_trans_time,
    cc_num,
    merchant,
    category,
    amt,
    `first`,
    `last`,
    gender,
    street,
    city,
    state,
    zip,
    lat,
    `long`,
    city_pop,
    job,
    dob,
    trans_num,
    unix_time,
    merch_lat,
    merch_long,
    is_fraud,
    merch_zipcode,
    _timestamp AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message
FROM staging.credit_card_transaction_queue;

-- создание таблицы для ошибочных записей или записей с битым JSON
DROP TABLE IF EXISTS staging.credit_card_transaction_errors;

CREATE TABLE staging.credit_card_transaction_errors
(	
	`Unnamed: 0` Nullable(String),
	trans_date_trans_time Nullable(String),
    cc_num Nullable(String),
    merchant Nullable(String),
    category Nullable(String),
    amt Nullable(String),
    first Nullable(String),
    last Nullable(String),
    gender Nullable(String),
    street Nullable(String),
    city Nullable(String),
    state Nullable(String),
    zip Nullable(String),
    lat Nullable(String),
    long Nullable(String),
    city_pop Nullable(String),
    job Nullable(String),
    dob Nullable(String),
    trans_num Nullable(String),
    unix_time Nullable(String),
    merch_lat Nullable(String),
    merch_long Nullable(String),
    is_fraud Nullable(String),
    merch_zipcode Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
	_topic LowCardinality(String),
	_partition UInt64,
	_offset UInt64,
	_error Nullable(String),
	_raw_message Nullable(String),
	raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
	record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
	error_reason LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset);

-- Параметризованное VIEW: возвращает только валидные строки
DROP VIEW IF EXISTS staging.credit_card_transaction_valid_view;

CREATE VIEW staging.credit_card_transaction_valid_view
(
    trans_date_trans_time DateTime('Europe/Moscow'),
    cc_num Int64,
    merchant Nullable(String),
    category Nullable(String),
    amt Decimal(18, 2),
    first Nullable(String),
    last Nullable(String),
    gender Nullable(String),
    street Nullable(String),
    city Nullable(String),
    state Nullable(String),
    zip Nullable(Int64),
    lat Float64,
    `long` Float64,
    city_pop Int32,
    job Nullable(String),
    dob Nullable(Date),
    trans_num String,
    unix_time Int64,
    merch_lat Float64,
    merch_long Float64,
    is_fraud UInt8,
    merch_zipcode Nullable(Float64),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS
    (
        SELECT *
        FROM staging.credit_card_transaction_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
          AND _error = ''
    ),
    q1 AS
    (
        SELECT *,
            parseDateTimeBestEffortOrNull(toString(trans_date_trans_time)) AS parsed_datetime,
            toInt64OrNull(toString(cc_num)) AS parsed_cc_num,
            toDecimal64OrNull(toString(amt), 2) AS parsed_amt,
            toInt64OrNull(toString(zip)) AS parsed_zip,
            toFloat64OrNull(toString(lat)) AS parsed_lat,
            toFloat64OrNull(toString(`long`)) AS parsed_long,
            toInt32OrNull(toString(city_pop)) AS parsed_city_pop,
            toDateOrNull(toString(dob)) AS parsed_dob,
            toInt64OrNull(toString(unix_time)) AS parsed_unix_time,
            toFloat64OrNull(toString(merch_lat)) AS parsed_merch_lat,
            toFloat64OrNull(toString(merch_long)) AS parsed_merch_long,
            toUInt8OrNull(toString(is_fraud)) AS parsed_is_fraud,
            toFloat64OrNull(toString(merch_zipcode)) AS parsed_merch_zipcode
        FROM q0
    )
SELECT
    toDateTime(assumeNotNull(parsed_datetime), 'Europe/Moscow') AS trans_date_trans_time,
    assumeNotNull(parsed_cc_num) AS cc_num,
    merchant,
    category,
    assumeNotNull(parsed_amt) AS amt,
    first,
    last,
    gender,
    street,
    city,
    state,
    parsed_zip AS zip,
    assumeNotNull(parsed_lat) AS lat,
    assumeNotNull(parsed_long) AS `long`,
    assumeNotNull(parsed_city_pop) AS city_pop,
    job,
    parsed_dob AS dob,
    trans_num,
    assumeNotNull(parsed_unix_time) AS unix_time,
    assumeNotNull(parsed_merch_lat) AS merch_lat,
    assumeNotNull(parsed_merch_long) AS merch_long,
    assumeNotNull(parsed_is_fraud) AS is_fraud,
    parsed_merch_zipcode AS merch_zipcode,
    record_inserted_at AS raw_record_inserted_at
FROM q1
where
	(_error IS NULL OR _error = '')
    AND isNotNull(parsed_datetime)
    AND isNotNull(parsed_cc_num) 
    AND trimBoth(toString(cc_num)) != ''
    AND isNotNull(parsed_amt)
    AND parsed_amt > 0
    AND isNotNull(parsed_unix_time)
    AND parsed_unix_time > 0
    AND ifNull(toString(is_fraud), '') IN ('0', '1')
    AND isNotNull(parsed_lat)
    AND parsed_lat BETWEEN -90 AND 90
    AND isNotNull(parsed_long)
    AND parsed_long BETWEEN -180 AND 180
    AND isNotNull(parsed_merch_lat)
    AND parsed_merch_lat BETWEEN -90 AND 90
    AND isNotNull(parsed_merch_long)
    AND parsed_merch_long BETWEEN -180 AND 180
    AND isNotNull(parsed_city_pop)
    AND parsed_city_pop > 0
    AND parsed_dob IS NOT NULL
    AND parsed_dob < toDate(parsed_datetime)
    AND gender IS NOT NULL
    AND upper(gender) IN ('F', 'M')
    AND merchant IS NOT NULL
    AND trimBoth(merchant) != ''
    AND category IS NOT NULL
    AND trimBoth(category) != ''
    AND trans_num IS NOT NULL
    AND trimBoth(trans_num) != ''
    ;

DROP VIEW IF EXISTS staging.credit_card_transaction_errors_view;
-- Параметризованное VIEW карантина: возвращает все невалидные строки
CREATE VIEW staging.credit_card_transaction_errors_view
(
    `Unnamed: 0` Nullable(String),
    trans_date_trans_time Nullable(String),
    cc_num Nullable(String),
    merchant Nullable(String),
    category Nullable(String),
    amt Nullable(String),
    `first` Nullable(String),
    `last` Nullable(String),
    gender Nullable(String),
    street Nullable(String),
    city Nullable(String),
    state Nullable(String),
    zip Nullable(String),
    lat Nullable(String),
    `long` Nullable(String),
    city_pop Nullable(String),
    job Nullable(String),
    dob Nullable(String),
    trans_num Nullable(String),
    unix_time Nullable(String),
    merch_lat Nullable(String),
    merch_long Nullable(String),
    is_fraud Nullable(String),
    merch_zipcode Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String)
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS
    (
        SELECT *
        FROM staging.credit_card_transaction_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    ),
    q1 AS
    (
        SELECT *,
            parseDateTimeBestEffortOrNull(ifNull(trans_date_trans_time, '')) AS parsed_datetime,
            toDecimal64OrNull(amt, 2) AS parsed_amt,
            parseDateTimeBestEffortOrNull(ifNull(dob, '')) AS parsed_dob,
            toFloat64OrNull(lat) AS parsed_lat,
            toFloat64OrNull(`long`) AS parsed_long,
            toFloat64OrNull(merch_lat) AS parsed_merch_lat,
            toFloat64OrNull(merch_long) AS parsed_merch_long,
            toInt64OrNull(city_pop) AS parsed_city_pop,
            toInt64OrNull(unix_time) AS parsed_unix_time,
            toInt64OrNull(cc_num) AS parsed_cc_num
        FROM q0
    )
SELECT
    `Unnamed: 0`,
    trans_date_trans_time,
    cc_num,
    merchant,
    category,
    amt,
    `first`,
    `last`,
    gender,
    street,
    city,
    state,
    zip,
    lat,
    `long`,
    city_pop,
    job,
    dob,
    trans_num,
    unix_time,
    merch_lat,
    merch_long,
    is_fraud,
    merch_zipcode,
    _message_timestamp,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message,
    record_inserted_at AS raw_record_inserted_at,
    multiIf(
        notEmpty(ifNull(_error, '')), 'kafka_json_parse_error',
        isNull(parsed_datetime), 'invalid_transaction_datetime',
        isNull(parsed_amt) OR parsed_amt <= 0, 'invalid_amount',
        trimBoth(ifNull(cc_num, '')) = '', 'missing_cc_num',
        trimBoth(ifNull(trans_num, '')) = '', 'missing_trans_num',
        upper(ifNull(gender, '')) NOT IN ('M', 'F'), 'invalid_gender',
        ifNull(is_fraud, '') NOT IN ('0', '1'), 'invalid_is_fraud',
        isNull(parsed_dob) OR parsed_dob > today(), 'invalid_dob',
        isNull(parsed_lat) OR parsed_lat < -90 OR parsed_lat > 90, 'invalid_latitude',
        isNull(parsed_long) OR parsed_long < -180 OR parsed_long > 180, 'invalid_longitude',
        isNull(parsed_merch_lat) OR parsed_merch_lat < -90 OR parsed_merch_lat > 90, 'invalid_merchant_latitude',
        isNull(parsed_merch_long) OR parsed_merch_long < -180 OR parsed_merch_long > 180, 'invalid_merchant_longitude',
        isNull(parsed_city_pop) OR parsed_city_pop < 0, 'invalid_city_population',
        isNull(parsed_unix_time) OR parsed_unix_time <= 0, 'invalid_unix_time',
        trimBoth(ifNull(merchant, '')) = '', 'missing_merchant',
        trimBoth(ifNull(category, '')) = '', 'missing_category',
        'other_validation_error'
    ) AS error_reason
FROM q1
WHERE
    notEmpty(ifNull(_error, ''))
    OR isNull(parsed_datetime)
    OR isNull(parsed_amt)
    OR parsed_amt <= 0
    OR isNull(parsed_cc_num)
    OR trimBoth(ifNull(cc_num, '')) = ''
    OR trimBoth(ifNull(trans_num, '')) = ''
    OR upper(ifNull(gender, '')) NOT IN ('M', 'F')
    OR ifNull(is_fraud, '') NOT IN ('0', '1')
    OR isNull(parsed_dob)
    OR parsed_dob >= toDate(parsed_datetime)
    OR isNull(parsed_lat)
    OR parsed_lat < -90
    OR parsed_lat > 90
    OR isNull(parsed_long)
    OR parsed_long < -180
    OR parsed_long > 180
    OR isNull(parsed_merch_lat)
    OR parsed_merch_lat < -90
    OR parsed_merch_lat > 90
    OR isNull(parsed_merch_long)
    OR parsed_merch_long < -180
    OR parsed_merch_long > 180
    OR isNull(parsed_city_pop)
    OR parsed_city_pop <= 0
    OR isNull(parsed_unix_time)
    OR parsed_unix_time <= 0
	OR trimBoth(ifNull(merchant, '')) = ''
    OR trimBoth(ifNull(category, '')) = '';

-- Основной слой очищенных и типизированных данных
DROP TABLE IF EXISTS storage.credit_card_transaction_clean;

CREATE TABLE storage.credit_card_transaction_clean
(
    trans_date_trans_time DateTime64(3, 'Europe/Moscow'),
    cc_num String,
    merchant Nullable(String),
    category Nullable(String),
    amt Decimal(18, 2),
    `first` Nullable(String),
    `last` Nullable(String),
    gender Nullable(String),
    street Nullable(String),
    city Nullable(String),
    state Nullable(String),
    zip Nullable(String),
    lat Float64,
    `long` Float64,
    city_pop Int32,
    job Nullable(String),
    dob Nullable(Date),
    trans_num String,
    unix_time Int64,
    merch_lat Float64,
    merch_long Float64,
    is_fraud UInt8,
    merch_zipcode Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    -- Skip indexes
    INDEX idx_raw_record_inserted_at raw_record_inserted_at TYPE minmax GRANULARITY 4,
    INDEX idx_trans_num trans_num TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(trans_date_trans_time)
ORDER BY(trans_date_trans_time, cc_num, trans_num);

-- создание проекции 
ALTER TABLE storage.credit_card_transaction_clean
ADD PROJECTION projection_by_category_fraud
(
    SELECT
        category,
        is_fraud,
        count()
    GROUP BY
        category,
        is_fraud
);

-- материализация проекции 
ALTER TABLE storage.credit_card_transaction_clean
MATERIALIZE PROJECTION projection_by_category_fraud;

-- Аналитическая витрина для анализа транзакционной активности по кредитным картам
DROP TABLE IF EXISTS data_marts.credit_card_transaction_mart;

CREATE TABLE data_marts.credit_card_transaction_mart
(
    transaction_date Date,
    state String,
    category LowCardinality(String),
    transaction_count AggregateFunction(count),
    total_amount AggregateFunction(sum, Decimal(18, 2)),
    average_amount AggregateFunction(avg, Decimal(18, 2)),
    min_amount AggregateFunction(min, Decimal(18, 2)),
    max_amount AggregateFunction(max, Decimal(18, 2)),
    unique_cards AggregateFunction(uniq, String),
    amount_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(transaction_date)
ORDER BY( transaction_date, state, category);

-- Реактивное представление (MV), автоматически обновляющее витрину
DROP VIEW IF EXISTS data_marts.mv_credit_card_transaction_mart;

CREATE MATERIALIZED VIEW data_marts.mv_credit_card_transaction_mart
TO data_marts.credit_card_transaction_mart
AS
SELECT
    toDate(trans_date_trans_time) AS transaction_date,
    state,
    category,
    countState() AS transaction_count,
    sumState(amt) AS total_amount,
    avgState(amt) AS average_amount,
    minState(amt) AS min_amount,
    maxState(amt) AS max_amount,
    uniqState(cc_num) AS unique_cards,
    quantileTDigestState(0.95)(toFloat64(amt)) AS amount_p95
FROM storage.credit_card_transaction_clean
GROUP by transaction_date, state, category;

-- Пользовательское представление раскрывает бинарные состояния агрегатов в читаемые числа через *Merge-функции
DROP VIEW IF EXISTS data_marts.credit_card_transaction_mart_view;

CREATE VIEW data_marts.credit_card_transaction_mart_view
AS
SELECT
    transaction_date,
    state,
    category,
    countMerge(transaction_count) AS transaction_count,
    sumMerge(total_amount) AS total_amount,
    avgMerge(average_amount) AS average_amount,
    minMerge(min_amount) AS min_amount,
    maxMerge(max_amount) AS max_amount,
    uniqMerge(unique_cards) AS unique_cards,
    quantileTDigestMerge(0.95)(amount_p95) AS amount_p95
FROM data_marts.credit_card_transaction_mart
GROUP by transaction_date, state, category;

--Аналитическая витрина мошеннических операций (fraud-аналитика)
DROP TABLE IF EXISTS data_marts.credit_card_fraud_mart;

CREATE TABLE data_marts.credit_card_fraud_mart
(
    transaction_date Date,
    state String,
    category LowCardinality(String),
    transaction_count AggregateFunction(count),
    fraud_count AggregateFunction(sum, UInt64),
    normal_count AggregateFunction(sum, UInt64),
    fraud_amount AggregateFunction(sum, Decimal(18, 2)),
    normal_amount AggregateFunction(sum, Decimal(18, 2))
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(transaction_date)
ORDER BY (transaction_date, state, category);

-- Реактивное представление, автоматически наполняющее fraud-витрину
DROP VIEW IF EXISTS data_marts.mv_credit_card_fraud_mart;

CREATE MATERIALIZED VIEW data_marts.mv_credit_card_fraud_mart
TO data_marts.credit_card_fraud_mart
AS
SELECT
    toDate(trans_date_trans_time) AS transaction_date,
    state,
    category,
    countState() AS transaction_count,
    sumState(toUInt64(is_fraud = 1)) AS fraud_count,
    sumState(toUInt64(is_fraud = 0)) AS normal_count,
    sumState(if(is_fraud = 1, amt, CAST(0, 'Decimal(18,2)'))) AS fraud_amount,
    sumState(if(is_fraud = 0, amt, CAST(0, 'Decimal(18,2)'))) AS normal_amount
FROM storage.credit_card_transaction_clean
GROUP BY transaction_date, state, category;

-- Пользовательское VIEW раскрывает состояния через *Merge-функции
DROP VIEW IF EXISTS data_marts.credit_card_fraud_mart_view;

CREATE VIEW data_marts.credit_card_fraud_mart_view
AS
SELECT
    transaction_date,
    state,
    category,
    countMerge(transaction_count) AS transaction_count,
    sumMerge(fraud_count) AS fraud_count,
    sumMerge(normal_count) AS normal_count,
    sumMerge(fraud_amount) AS fraud_amount,
    sumMerge(normal_amount) AS normal_amount,
    if(fraud_count = 0, 0, fraud_amount / fraud_count) AS fraud_average_amount,
    if(normal_count = 0, 0, normal_amount / normal_count) AS normal_average_amount,
    if(transaction_count = 0, 0, fraud_count * 100.0 / transaction_count) AS fraud_percentage
FROM data_marts.credit_card_fraud_mart
GROUP BY transaction_date, state, category;



