-- Создаем базы данных (3 слоя)
DROP DATABASE IF EXISTS staging;
CREATE DATABASE IF NOT EXISTS staging;

DROP DATABASE IF EXISTS storage;
CREATE DATABASE IF NOT EXISTS storage;

DROP DATABASE IF EXISTS data_marts;
CREATE DATABASE IF NOT EXISTS data_marts;

-- 1 слой (Сырой слой и карантин ошибок)

-- Таблица-очередь на движке ENGINE = Kafka
DROP TABLE IF EXISTS staging.coffee_queue;

CREATE TABLE staging.coffee_queue
(
    series_id Nullable(String),
    series_title Nullable(String),
    canonical_url Nullable(String),
    geography_type Nullable(String),
    geography_id Nullable(String),
    geography_label Nullable(String),
    observed_date Nullable(String),
    product_name Nullable(String),
    quantity_value Nullable(String),
    quantity_unit Nullable(String),
    quantity_name Nullable(String),
    price_amount Nullable(String),
    currency_code Nullable(String),
    normalized_price_amount Nullable(String),
    normalized_quantity_value Nullable(String),
    normalized_quantity_unit Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'coffee_pod_capsule_stream',
    kafka_group_name = 'clickhouse_coffee_group',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream',
    kafka_num_consumers = 3,
    kafka_flush_interval_ms = 10000,
    kafka_max_block_size = 10000;
   
-- Таблица хранения сырых данных
DROP TABLE IF EXISTS staging.coffee_raw;
CREATE TABLE IF NOT EXISTS staging.coffee_raw
(
    series_id Nullable(String),
    series_title Nullable(String),
    canonical_url Nullable(String),
    geography_type Nullable(String),
    geography_id Nullable(String),
    geography_label Nullable(String),
    observed_date Nullable(String),
    product_name Nullable(String),
    quantity_value Nullable(String),
    quantity_unit Nullable(String),
    quantity_name Nullable(String),
    price_amount Nullable(String),
    currency_code Nullable(String),
    normalized_price_amount Nullable(String),
    normalized_quantity_value Nullable(String),
    normalized_quantity_unit Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

-- Реактивное представление MATERIALIZED VIEW
DROP VIEW IF EXISTS staging.mv_coffee_kafka;
CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_coffee_kafka TO staging.coffee_raw
AS
SELECT
    series_id,
    series_title,
    canonical_url,
    geography_type,
    geography_id,
    geography_label,
    observed_date,
    product_name,
    quantity_value,
    quantity_unit,
    quantity_name,
    price_amount,
    currency_code,
    normalized_price_amount,
    normalized_quantity_value,
    normalized_quantity_unit,
    _timestamp AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message
FROM staging.coffee_queue;  

-- Таблица карантина отбракованных записей
DROP TABLE IF EXISTS staging.coffee_errors;
CREATE TABLE IF NOT EXISTS staging.coffee_errors 
(
    series_id Nullable(String),
    series_title Nullable(String),
    canonical_url Nullable(String),
    geography_type Nullable(String),
    geography_id Nullable(String),
    geography_label Nullable(String),
    observed_date Nullable(String),
    product_name Nullable(String),
    quantity_value Nullable(String),
    quantity_unit Nullable(String),
    quantity_name Nullable(String),
    price_amount Nullable(String),
    currency_code Nullable(String),
    normalized_price_amount Nullable(String),
    normalized_quantity_value Nullable(String),
    normalized_quantity_unit Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    error_reason LowCardinality(String),
    INDEX raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(record_inserted_at)
ORDER BY (error_reason, record_inserted_at);

-- Дополнительные skip-индексы для ускорения типичных запросов к таблице карантина
ALTER TABLE staging.coffee_errors 
ADD INDEX IF NOT EXISTS idx_record_inserted_at record_inserted_at TYPE minmax GRANULARITY 1;

ALTER TABLE staging.coffee_errors 
ADD INDEX IF NOT EXISTS idx_error_reason error_reason TYPE set(16) GRANULARITY 4;

ALTER TABLE staging.coffee_errors MATERIALIZE INDEX idx_record_inserted_at;
ALTER TABLE staging.coffee_errors MATERIALIZE INDEX idx_error_reason;

-- Параметризованные представления
DROP VIEW IF EXISTS staging.coffee_valid_view;

CREATE VIEW staging.coffee_valid_view
(
    series_id String,
    series_title String,
    canonical_url String,
    geography_type String,
    geography_id String,
    geography_label String,
    observed_date Date,
    product_name String,
    quantity_value UInt32,
    quantity_unit Enum8('units' = 1, 'unknown' = 2),
    quantity_name String,
    price_amount Decimal(10, 2),
    currency_code String,
    normalized_price_amount Nullable(Decimal(10, 2)),
    normalized_quantity_value Nullable(UInt32),
    normalized_quantity_unit Enum8('units' = 1, 'unknown' = 2),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
q0 AS (
    SELECT * FROM staging.coffee_raw
    WHERE record_inserted_at > inserted_start
      AND record_inserted_at <= inserted_end
)
SELECT
    series_id, series_title, canonical_url, geography_type,
    geography_id, geography_label,
    toDateOrNull(observed_date) AS observed_date,
    product_name,
    toUInt32(toFloat64OrNull(quantity_value)) AS quantity_value,
    quantity_unit, quantity_name,
    toDecimal64(toFloat64OrNull(price_amount), 2) AS price_amount,
    currency_code,
    toDecimal64(toFloat64OrNull(normalized_price_amount), 2) AS normalized_price_amount,
    toUInt32(toFloat64OrNull(normalized_quantity_value)) AS normalized_quantity_value,
    normalized_quantity_unit,
    record_inserted_at AS raw_record_inserted_at
FROM q0 yt
WHERE empty(yt._error)
    AND yt.series_id IS NOT NULL AND yt.series_id != ''
    AND yt.geography_id IS NOT NULL AND yt.geography_id != ''
    AND toDateOrNull(yt.observed_date) IS NOT NULL
    AND yt.product_name IS NOT NULL AND yt.product_name != ''
    AND toFloat64OrNull(yt.quantity_value) IS NOT NULL
    AND toFloat64OrNull(yt.quantity_value) >= 0
    AND toFloat64OrNull(yt.price_amount) IS NOT NULL
    AND toFloat64OrNull(yt.price_amount) > 0
    AND yt.currency_code IS NOT NULL AND yt.currency_code != ''
;


DROP VIEW IF EXISTS staging.coffee_errors_view;

CREATE VIEW staging.coffee_errors_view
(
    series_id Nullable(String),
    series_title Nullable(String),
    canonical_url Nullable(String),
    geography_type Nullable(String),
    geography_id Nullable(String),
    geography_label Nullable(String),
    observed_date Nullable(String),
    product_name Nullable(String),
    quantity_value Nullable(String),
    quantity_unit Nullable(String),
    quantity_name Nullable(String),
    price_amount Nullable(String),
    currency_code Nullable(String),
    normalized_price_amount Nullable(String),
    normalized_quantity_value Nullable(String),
    normalized_quantity_unit Nullable(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    error_reason LowCardinality(String)
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
q0 AS (
    SELECT * FROM staging.coffee_raw
    WHERE record_inserted_at > inserted_start
      AND record_inserted_at <= inserted_end
)
SELECT
    series_id, series_title, canonical_url, geography_type,
    geography_id, geography_label, observed_date, product_name,
    quantity_value, quantity_unit, quantity_name,
    price_amount, currency_code,
    normalized_price_amount, normalized_quantity_value, normalized_quantity_unit,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    record_inserted_at AS raw_record_inserted_at,
    _topic, _partition, _offset, _error, _raw_message,
    multiIf(
        NOT empty(_error), 'kafka_json_parse_error',
        yt.series_id IS NULL OR yt.series_id = '', 'empty_series_id',
        yt.geography_id IS NULL OR yt.geography_id = '', 'empty_geography_id',
        toDateOrNull(yt.observed_date) IS NULL, 'invalid_date',
        yt.product_name IS NULL OR yt.product_name = '', 'empty_product_name',
        toFloat64OrNull(yt.quantity_value) IS NULL, 'invalid_quantity_format',
        toFloat64OrNull(yt.quantity_value) < 0, 'negative_quantity',
        toFloat64OrNull(yt.price_amount) IS NULL, 'invalid_price_format',
        toFloat64OrNull(yt.price_amount) <= 0, 'non_positive_price',
        yt.currency_code IS NULL OR yt.currency_code = '', 'empty_currency_code',
        'unknown_error'
    ) AS error_reason
FROM q0 yt
WHERE NOT empty(_error)
    OR yt.series_id IS NULL OR yt.series_id = ''
    OR yt.geography_id IS NULL OR yt.geography_id = ''
    OR toDateOrNull(yt.observed_date) IS NULL
    OR yt.product_name IS NULL OR yt.product_name = ''
    OR toFloat64OrNull(yt.quantity_value) IS NULL OR toFloat64OrNull(yt.quantity_value) < 0
    OR toFloat64OrNull(yt.price_amount) IS NULL OR toFloat64OrNull(yt.price_amount) <= 0
    OR yt.currency_code IS NULL OR yt.currency_code = ''
;

-- 2 слой (Основной слой очищенных и типизированных данных)

-- Основная таблица 
DROP TABLE IF EXISTS storage.coffee_clean;
CREATE TABLE IF NOT EXISTS storage.coffee_clean 
(
    series_id LowCardinality(String),
    series_title LowCardinality(String),
    canonical_url String,
    geography_type LowCardinality(String),
    geography_id LowCardinality(String),
    geography_label LowCardinality(String),
    observed_date Date,
    product_name LowCardinality(String),
    quantity_value UInt32,
    quantity_unit Enum8(
    	'units' = 1, 
    	'unknown' = 2
    ),
    quantity_name LowCardinality(String),
    price_amount Decimal(10, 2),
    currency_code LowCardinality(String),
    normalized_price_amount Nullable(Decimal(10, 2)),
    normalized_quantity_value Nullable(UInt32),
    normalized_quantity_unit Enum8(
    	'units' = 1,
    	'unknown' = 2
    ),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(observed_date)
ORDER BY (geography_id, product_name, observed_date);

-- skip-индексы для оптимизации 
ALTER TABLE storage.coffee_clean 
ADD INDEX IF NOT EXISTS idx_price_amount price_amount TYPE minmax GRANULARITY 4;

ALTER TABLE storage.coffee_clean 
ADD INDEX IF NOT EXISTS idx_product_name product_name TYPE bloom_filter(0.01) GRANULARITY 4;

ALTER TABLE storage.coffee_clean 
ADD INDEX IF NOT EXISTS idx_raw_inserted_at raw_record_inserted_at TYPE minmax GRANULARITY 1;

-- Проекция для ускорения агрегации по регионам и дням
ALTER TABLE storage.coffee_clean 
DROP PROJECTION IF EXISTS projection_region_daily;

ALTER TABLE storage.coffee_clean 
    ADD PROJECTION IF NOT EXISTS projection_region_daily (
        SELECT
            geography_label,
            observed_date,
            count() AS cnt,
            sum(price_amount) AS sum_price,
            avg(price_amount) AS average_price,
            quantileTDigest(0.95)(toFloat64(price_amount)) AS quantile_price
        GROUP BY geography_label, observed_date
    );

ALTER TABLE storage.coffee_clean MATERIALIZE INDEX idx_price_amount;
ALTER TABLE storage.coffee_clean MATERIALIZE INDEX idx_product_name;
ALTER TABLE storage.coffee_clean MATERIALIZE INDEX idx_raw_inserted_at;
ALTER TABLE storage.coffee_clean MATERIALIZE PROJECTION projection_region_daily;

-- 3 слой (Слой аналитической витрин)

-- 1-ая аналитическая витрина (агрегация по регионам и дням)
DROP TABLE IF EXISTS data_marts.coffee_price_region_day;

CREATE TABLE data_marts.coffee_price_region_day
(
    observed_date Date,
    geography_label LowCardinality(String),
    product_name LowCardinality(String),
    observations AggregateFunction(count),
    total_price_sum AggregateFunction(sum, Decimal(10,2)),
    average_price AggregateFunction(avg, Decimal(10,2)),
    min_price AggregateFunction(min, Decimal(10,2)),
    max_price AggregateFunction(max, Decimal(10,2)),
    quantile95_price AggregateFunction(quantileTDigest(0.95), Float64),
    total_packages AggregateFunction(sum, UInt32)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(observed_date)
ORDER BY (geography_label, product_name, observed_date);


DROP VIEW IF EXISTS data_marts.mv_coffee_price_region_day;

CREATE MATERIALIZED VIEW data_marts.mv_coffee_price_region_day
TO data_marts.coffee_price_region_day
(
    observed_date Date,
    geography_label LowCardinality(String),
    product_name LowCardinality(String),
    observations AggregateFunction(count),
    total_price_sum AggregateFunction(sum, Decimal(10,2)),
    average_price AggregateFunction(avg, Decimal(10,2)),
    min_price AggregateFunction(min, Decimal(10,2)),
    max_price AggregateFunction(max, Decimal(10,2)),
    quantile95_price AggregateFunction(quantileTDigest(0.95), Float64),
    total_packages AggregateFunction(sum, UInt32)
)
AS
SELECT
    observed_date,
    geography_label,
    product_name,
    countState() AS observations,
    sumState(price_amount) AS total_price_sum,
    avgState(price_amount) AS average_price,
    minState(price_amount) AS min_price,
    maxState(price_amount) AS max_price,
    quantileTDigestState(0.95)(toFloat64(price_amount)) AS quantile95_price,
    sumState(quantity_value) AS total_packages
FROM storage.coffee_clean
GROUP BY observed_date, geography_label, product_name;

DROP VIEW IF EXISTS data_marts.v_coffee_price_region_day;

CREATE VIEW IF NOT EXISTS data_marts.v_coffee_price_region_day
AS
SELECT
    observed_date,
    geography_label,
    product_name,
    countMerge(observations) AS observations,
    sumMerge(total_price_sum) AS total_price_sum,
    avgMerge(average_price) AS average_price,
    minMerge(min_price) AS min_price,
    maxMerge(max_price) AS max_price,
    quantileTDigestMerge(0.95)(quantile95_price) AS quantile95_price,
    sumMerge(total_packages) AS total_packages
FROM data_marts.coffee_price_region_day
GROUP BY observed_date, geography_label, product_name;

-- 2-ая аналитическая витрина (агрегация по продуктам и дням)
DROP TABLE IF EXISTS data_marts.coffee_price_product_day;

CREATE TABLE data_marts.coffee_price_product_day
(
    observed_date Date,
    product_name LowCardinality(String),
    observations AggregateFunction(count),
    regions AggregateFunction(countDistinct, LowCardinality(String)),
    total_price_sum AggregateFunction(sum, Decimal(10,2)),
    average_price AggregateFunction(avg, Decimal(10,2)),
    min_price AggregateFunction(min, Decimal(10,2)),
    max_price AggregateFunction(max, Decimal(10,2)),
    quantile95_price AggregateFunction(quantileTDigest(0.95), Float64),
    total_packages AggregateFunction(sum, UInt32)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(observed_date)
ORDER BY (product_name, observed_date);


DROP VIEW IF EXISTS data_marts.mv_coffee_price_product_day;

CREATE MATERIALIZED VIEW data_marts.mv_coffee_price_product_day
TO data_marts.coffee_price_product_day
(
    observed_date Date,
    product_name LowCardinality(String),
    observations AggregateFunction(count),
    regions AggregateFunction(countDistinct, LowCardinality(String)),
    total_price_sum AggregateFunction(sum, Decimal(10,2)),
    average_price AggregateFunction(avg, Decimal(10,2)),
    min_price AggregateFunction(min, Decimal(10,2)),
    max_price AggregateFunction(max, Decimal(10,2)),
    quantile95_price AggregateFunction(quantileTDigest(0.95), Float64),
    total_packages AggregateFunction(sum, UInt32)
)
AS
SELECT
    observed_date,
    product_name,
    countState() AS observations,
    countDistinctState(geography_label) AS regions,
    sumState(price_amount) AS total_price_sum,
    avgState(price_amount) AS average_price,
    minState(price_amount) AS min_price,
    maxState(price_amount) AS max_price,
    quantileTDigestState(0.95)(toFloat64(price_amount)) AS quantile95_price,
    sumState(quantity_value) AS total_packages
FROM storage.coffee_clean
GROUP BY observed_date, product_name;

DROP VIEW IF EXISTS data_marts.v_coffee_price_product_day;

CREATE VIEW IF NOT EXISTS data_marts.v_coffee_price_product_day
AS
SELECT
    observed_date,
    product_name,
    countMerge(observations) AS observations,
    countDistinctMerge(regions) AS regions,
    sumMerge(total_price_sum) AS total_price_sum,
    avgMerge(average_price) AS average_price,
    minMerge(min_price) AS min_price,
    maxMerge(max_price) AS max_price,
    quantileTDigestMerge(0.95)(quantile95_price) AS quantile95_price,
    sumMerge(total_packages) AS total_packages
FROM data_marts.coffee_price_product_day
GROUP BY observed_date, product_name;

