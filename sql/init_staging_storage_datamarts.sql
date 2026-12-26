CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

DROP VIEW IF EXISTS data_marts.oanda_daily_view;
DROP VIEW IF EXISTS data_marts.mv_oanda_daily_mart;
DROP TABLE IF EXISTS data_marts.oanda_daily_mart;

DROP TABLE IF EXISTS storage.oanda_clean;

DROP VIEW IF EXISTS staging.oanda_valid_view;
DROP VIEW IF EXISTS staging.oanda_errors_view;
DROP VIEW IF EXISTS staging.mv_oanda_kafka;

DROP TABLE IF EXISTS staging.oanda_errors;
DROP TABLE IF EXISTS staging.oanda_raw;
DROP TABLE IF EXISTS staging.oanda_queue;



-- ###################################################################################################
-- STAGING
-- ###################################################################################################

-- Таблица-очередь
CREATE TABLE staging.oanda_queue
(
    instrument Nullable(String),
    granularity Nullable(String),
    time Nullable(String),
    open Nullable(String),
    high Nullable(String),
    low Nullable(String),
    close Nullable(String),
    volume Nullable(String)
)
ENGINE = Kafka
SETTINGS 
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'oanda_stream',
    kafka_group_name = 'clickhouse_oanda_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_handle_error_mode = 'stream',
 	kafka_flush_interval_ms = 10000, -- копить до 10 секунд
    kafka_max_block_size = 10000;  -- или пока не наберется 10 тыс. строк

    
        
-- Таблица хранения сырых данных 
CREATE TABLE staging.oanda_raw
(
    instrument Nullable(String),
    granularity Nullable(String),
    time Nullable(String),
    open Nullable(String),
    high Nullable(String),
    low Nullable(String),
    close Nullable(String),
    volume Nullable(String),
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
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE
SETTINGS index_granularity = 8192;
    


-- Реактивное представление
CREATE MATERIALIZED VIEW staging.mv_oanda_kafka TO staging.oanda_raw
(
  	instrument Nullable(String),
    granularity Nullable(String),
    time Nullable(String),
    open Nullable(String),
    high Nullable(String),
    low Nullable(String),
    close Nullable(String),
    volume Nullable(String),
	_message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
	record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
	_topic LowCardinality(String),
	_partition UInt64,
	_offset UInt64,
	_error Nullable(String),
	_raw_message Nullable(String)
)
AS
SELECT
    instrument,
    granularity,
    time,
    open,
    high,
    low,
    close,
    volume,
    _timestamp_ms AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic,
    _partition,
    _offset,
    nullIf(_error, '') AS _error,
    _raw_message
FROM staging.oanda_queue;



-- Таблица карантина отбракованных записей
CREATE TABLE IF NOT EXISTS staging.oanda_errors
(
    instrument Nullable(String),
    granularity Nullable(String),
    time Nullable(String),
    open Nullable(String),
    high Nullable(String),
    low Nullable(String),
    close Nullable(String),
    volume Nullable(String),
    _topic LowCardinality(String),
	_partition UInt64,
	_offset UInt64,
	_error Nullable(String),
	_raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String),
    INDEX raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 60 DAY DELETE
SETTINGS index_granularity = 8192;



-- Параметризованные представления
CREATE VIEW staging.oanda_valid_view
(
    instrument Enum8(
        'AUD_USD' = 1,
        'EUR_USD' = 2,
        'GBP_USD' = 3,
        'USD_CHF' = 4,
        'USD_JPY' = 5
    ),
    granularity LowCardinality(String),
    time DateTime64(3, 'Europe/Moscow'),
    open Decimal(12, 5),
    high Decimal(12, 5),
    low Decimal(12, 5),
    close Decimal(12, 5),
    volume Decimal(12, 3),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
WITH 
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS (
        SELECT * FROM staging.oanda_raw
        WHERE 1 = 1
          AND record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT 
    assumeNotNull(q0.instrument) AS instrument,
    assumeNotNull(q0.granularity) AS granularity,
    assumeNotNull(parseDateTime64BestEffortOrNull(q0.time, 3, 'Europe/Moscow')) AS time,
    toDecimal64(assumeNotNull(q0.open), 5) AS open,
    toDecimal64(assumeNotNull(q0.high), 5) AS high,
    toDecimal64(assumeNotNull(q0.low), 5) AS low,
    toDecimal64(assumeNotNull(q0.close), 5) AS close,
    toDecimal64(assumeNotNull(q0.volume), 3) AS volume,
    q0.record_inserted_at AS raw_record_inserted_at
FROM q0
WHERE 1 = 1
  AND NOT (
      q0._error IS NOT NULL
      OR q0.instrument IS NULL OR q0.instrument = ''
      OR q0.granularity IS NULL OR q0.granularity = ''
      OR q0.time IS NULL OR q0.time = ''
      OR q0.open IS NULL OR q0.open = ''
      OR q0.high IS NULL OR q0.high = ''
      OR q0.low IS NULL OR q0.low = ''
      OR q0.close IS NULL OR q0.close = ''
      OR q0.volume IS NULL OR q0.volume = ''
      OR q0.instrument NOT IN ('AUD_USD', 'EUR_USD', 'GBP_USD', 'USD_CHF', 'USD_JPY')
      OR q0.granularity != 'H1'
      OR parseDateTime64BestEffortOrNull(q0.time, 3, 'Europe/Moscow') IS NULL
      OR toDecimal64OrNull(q0.open, 5) IS NULL
      OR toDecimal64OrNull(q0.high, 5) IS NULL
      OR toDecimal64OrNull(q0.low, 5) IS NULL
      OR toDecimal64OrNull(q0.close, 5) IS NULL
      OR toDecimal64OrNull(q0.volume, 3) IS NULL
      OR toDecimal64OrNull(q0.open, 5) <= 0
      OR toDecimal64OrNull(q0.high, 5) <= 0
      OR toDecimal64OrNull(q0.low, 5) <= 0
      OR toDecimal64OrNull(q0.close, 5) <= 0
      OR toDecimal64OrNull(q0.volume, 3) < 0
      OR toDecimal64OrNull(q0.high, 5) < toDecimal64OrNull(q0.open, 5)
      OR toDecimal64OrNull(q0.high, 5) < toDecimal64OrNull(q0.close, 5)
      OR toDecimal64OrNull(q0.high, 5) < toDecimal64OrNull(q0.low, 5)
      OR toDecimal64OrNull(q0.low, 5) > toDecimal64OrNull(q0.open, 5)
      OR toDecimal64OrNull(q0.low, 5) > toDecimal64OrNull(q0.close, 5)
      OR toDecimal64OrNull(q0.low, 5) > toDecimal64OrNull(q0.high, 5)
  );



CREATE VIEW staging.oanda_errors_view
(
    instrument Nullable(String),
    granularity Nullable(String),
    time Nullable(String),
    open Nullable(String),
    high Nullable(String),
    low Nullable(String),
    close Nullable(String),
    volume Nullable(String),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String)
)
AS
WITH 
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS (
        SELECT * FROM staging.oanda_raw
        WHERE 1 = 1
          AND record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT
    instrument,
    granularity,
    time,
    open,
    high,
    low,
    close,
    volume,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message,
    record_inserted_at AS raw_record_inserted_at,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    multiIf(
        _error IS NOT NULL, 'kafka_json_parse_error',
        instrument IS NULL OR instrument = ''
            OR granularity IS NULL OR granularity = ''
            OR time IS NULL OR time = ''
            OR open IS NULL OR open = ''
            OR high IS NULL OR high = ''
            OR low IS NULL OR low = ''
            OR close IS NULL OR close = ''
            OR volume IS NULL OR volume = '', 'missing_required_fields',
        instrument NOT IN ('AUD_USD', 'EUR_USD', 'GBP_USD', 'USD_CHF', 'USD_JPY'), 'bad_instrument',
        granularity != 'H1', 'bad_granularity',
        parseDateTime64BestEffortOrNull(time, 3, 'Europe/Moscow') IS NULL, 'bad_time_format',
        toDecimal64OrNull(open, 5) IS NULL
            OR toDecimal64OrNull(high, 5) IS NULL
            OR toDecimal64OrNull(low, 5) IS NULL
            OR toDecimal64OrNull(close, 5) IS NULL
            OR toDecimal64OrNull(volume, 3) IS NULL, 'bad_numeric_param',
        toDecimal64OrNull(open, 5) <= 0
            OR toDecimal64OrNull(high, 5) <= 0
            OR toDecimal64OrNull(low, 5) <= 0
            OR toDecimal64OrNull(close, 5) <= 0
            OR toDecimal64OrNull(volume, 3) < 0, 'non_positive_values',
        toDecimal64OrNull(high, 5) < toDecimal64OrNull(open, 5)
            OR toDecimal64OrNull(high, 5) < toDecimal64OrNull(close, 5)
            OR toDecimal64OrNull(high, 5) < toDecimal64OrNull(low, 5), 'incorrect_candle_high',
        toDecimal64OrNull(low, 5) > toDecimal64OrNull(open, 5)
            OR toDecimal64OrNull(low, 5) > toDecimal64OrNull(close, 5)
            OR toDecimal64OrNull(low, 5) > toDecimal64OrNull(high, 5), 'incorrect_candle_low',
        'unknown'
    ) AS error_reason
FROM q0
WHERE 
    _error IS NOT NULL
    OR instrument IS NULL OR instrument = ''
    OR granularity IS NULL OR granularity = ''
    OR time IS NULL OR time = ''
    OR open IS NULL OR open = ''
    OR high IS NULL OR high = ''
    OR low IS NULL OR low = ''
    OR close IS NULL OR close = ''
    OR volume IS NULL OR volume = ''
    OR instrument NOT IN ('AUD_USD', 'EUR_USD', 'GBP_USD', 'USD_CHF', 'USD_JPY')
    OR granularity != 'H1'
    OR parseDateTime64BestEffortOrNull(time, 3, 'Europe/Moscow') IS NULL
    OR toDecimal64OrNull(open, 5) IS NULL
    OR toDecimal64OrNull(high, 5) IS NULL
    OR toDecimal64OrNull(low, 5) IS NULL
    OR toDecimal64OrNull(close, 5) IS NULL
    OR toDecimal64OrNull(volume, 3) IS NULL
    OR toDecimal64OrNull(open, 5) <= 0
    OR toDecimal64OrNull(high, 5) <= 0
    OR toDecimal64OrNull(low, 5) <= 0
    OR toDecimal64OrNull(close, 5) <= 0
    OR toDecimal64OrNull(volume, 3) < 0
    OR toDecimal64OrNull(high, 5) < toDecimal64OrNull(open, 5)
    OR toDecimal64OrNull(high, 5) < toDecimal64OrNull(close, 5)
    OR toDecimal64OrNull(high, 5) < toDecimal64OrNull(low, 5)
    OR toDecimal64OrNull(low, 5) > toDecimal64OrNull(open, 5)
    OR toDecimal64OrNull(low, 5) > toDecimal64OrNull(close, 5)
    OR toDecimal64OrNull(low, 5) > toDecimal64OrNull(high, 5);










-- ###################################################################################################
-- STORAGE
-- ###################################################################################################

CREATE TABLE IF NOT EXISTS storage.oanda_clean
(
    instrument Enum8(
        'AUD_USD' = 1,
        'EUR_USD' = 2,
        'GBP_USD' = 3,
        'USD_CHF' = 4,
        'USD_JPY' = 5
    ),
    granularity LowCardinality(String),
    time DateTime64(3, 'Europe/Moscow'),
    open Decimal(12, 5),
    high Decimal(12, 5),
    low Decimal(12, 5),
    close Decimal(12, 5),
    volume Decimal(12, 3),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),

    INDEX idx_volume_minmax volume TYPE minmax GRANULARITY 1,
    INDEX idx_record_inserted_at_minmax record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX idx_raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1,

    PROJECTION p_volume_instrument_time
    (
        SELECT
            time,
            instrument,
            open,
            high,
            low,
            close,
            volume
        ORDER BY (volume, instrument, time)
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(time)
ORDER BY (instrument, time)
SETTINGS index_granularity = 8192;

ALTER TABLE storage.oanda_clean 
ADD PROJECTION p_agg_by_instrument 
(
    SELECT instrument, count(), sum(volume) 
    GROUP BY instrument
);

ALTER TABLE storage.oanda_clean 
MATERIALIZE PROJECTION p_agg_by_instrument 
SETTINGS mutations_sync = 1;









-- ###################################################################################################
-- DATA MARTS
-- ###################################################################################################

-- Витрина данных
CREATE TABLE data_marts.oanda_daily_mart
(
    trade_date Date,
    instrument Enum8(
        'AUD_USD' = 1,
        'EUR_USD' = 2,
        'GBP_USD' = 3,
        'USD_CHF' = 4,
        'USD_JPY' = 5
    ),
    candles_cnt AggregateFunction(count), --Количество свечей за день
    total_volume AggregateFunction(sum, Decimal(12, 3)), -- Объём торгов за день
    avg_volatility AggregateFunction(avg, Decimal(12, 5)), -- Средняя волатильность свечи
    day_high AggregateFunction(max, Decimal(12, 5)), -- Наибольшее значение свечи за день
    day_low AggregateFunction(min, Decimal(12, 5)), -- Наименьшее значение свечи за день
    p95_volume AggregateFunction(quantileTDigest(0.95), Float64) -- p95 значения volume
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(trade_date)
ORDER BY (instrument, trade_date);



-- Реактивное представление над storage.oanda_clean
CREATE MATERIALIZED VIEW data_marts.mv_oanda_daily_mart
TO data_marts.oanda_daily_mart
(
	trade_date Date,
    instrument Enum8(
        'AUD_USD' = 1,
        'EUR_USD' = 2,
        'GBP_USD' = 3,
        'USD_CHF' = 4,
        'USD_JPY' = 5
    ),
    candles_cnt AggregateFunction(count), --Количество свечей за день
    total_volume AggregateFunction(sum, Decimal(12, 3)), -- Объём торгов за день
    avg_volatility AggregateFunction(avg, Decimal(12, 5)), -- Средняя волатильность свечи
    day_high AggregateFunction(max, Decimal(12, 5)), -- Наибольшее значение свечи за день
    day_low AggregateFunction(min, Decimal(12, 5)), -- Наименьшее значение свечи за день
    p95_volume AggregateFunction(quantileTDigest(0.95), Float64) -- p95 значения volume
)
AS
SELECT
    toDate(time) AS trade_date,
    instrument,
    countState() AS candles_cnt,
    sumState(volume) AS total_volume,
    avgState(toDecimal64(high - low, 5)) AS avg_volatility,
    maxState(high) AS day_high,
    minState(low) AS day_low,
    quantileTDigestState(0.95)(toFloat64(volume)) AS p95_volume
FROM storage.oanda_clean
GROUP BY trade_date, instrument;



-- Обычное VIEW поверх таблицы AggregatingMergeTree для бизнес-пользователей
CREATE VIEW data_marts.oanda_daily_view AS
SELECT
    trade_date,
    instrument,
    countMerge(candles_cnt) AS candles_cnt,
    sumMerge(total_volume) AS total_volume,
    round(avgMerge(avg_volatility), 5) AS avg_volatility,
    maxMerge(day_high) AS day_high,
    minMerge(day_low) AS day_low,
    round(quantileTDigestMerge(0.95)(p95_volume), 3) AS p95_volume
FROM data_marts.oanda_daily_mart
GROUP BY trade_date, instrument
ORDER BY trade_date DESC, instrument;


    