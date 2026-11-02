-- One Kafka engine table per topic feeds a materialized view into a target table.
-- Kafka tables keep JSON types as sent; the MVs convert them. Bad rows are skipped, never
-- fatal: unparseable JSON via kafka_handle_error_mode = 'stream' + _error, and valid JSON
-- with missing or malformed fields via the *OrNull parsers + WHERE. A single throwing row
-- would otherwise make the consumer retry the same batch forever and stall ingestion.
-- TTLs key on ingested_at because Sparkov event times are from 2019-2020.

CREATE DATABASE IF NOT EXISTS fraud;

-- transactions.v1
CREATE TABLE fraud.transactions (
    transaction_id String,
    card_id String,
    event_time DateTime64(3, 'UTC'),
    amount Decimal64(2),
    currency LowCardinality(String),
    merchant_id String,
    category LowCardinality(String),
    channel LowCardinality(String),
    lat Float64,
    lon Float64,
    produced_at DateTime64(3, 'UTC'),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = MergeTree
ORDER BY (card_id, event_time)
TTL toDateTime(ingested_at) + INTERVAL 30 DAY;

CREATE TABLE fraud.kafka_transactions (
    transaction_id String, card_id String, event_time String, amount String, currency String,
    merchant_id String, category String, channel String, lat Float64, lon Float64,
    produced_at String, schema_version UInt8
) ENGINE = Kafka SETTINGS
    kafka_broker_list = 'kafka:9092', kafka_topic_list = 'transactions.v1',
    kafka_group_name = 'clickhouse_transactions', kafka_format = 'JSONEachRow',
    kafka_flush_interval_ms = 500, kafka_handle_error_mode = 'stream';

CREATE MATERIALIZED VIEW fraud.mv_transactions TO fraud.transactions AS
SELECT * FROM (
    SELECT transaction_id, card_id,
           parseDateTime64BestEffortOrNull(event_time, 3, 'UTC') AS event_time,
           toDecimal64OrNull(amount, 2) AS amount,
           currency, merchant_id, category, channel, lat, lon,
           parseDateTime64BestEffortOrNull(produced_at, 3, 'UTC') AS produced_at
    FROM fraud.kafka_transactions WHERE _error = ''
) WHERE transaction_id != '' AND event_time IS NOT NULL AND amount IS NOT NULL AND produced_at IS NOT NULL;

-- decisions.v1: at-least-once from Flink, so duplicates collapse on transaction_id.
CREATE TABLE fraud.decisions (
    transaction_id String,
    card_id String,
    decision LowCardinality(String),
    score Float64,
    reasons Array(String),
    model_version LowCardinality(String),
    event_time DateTime64(3, 'UTC'),
    decided_at DateTime64(3, 'UTC'),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(decided_at)
ORDER BY transaction_id
TTL toDateTime(ingested_at) + INTERVAL 30 DAY;

CREATE TABLE fraud.kafka_decisions (
    transaction_id String, card_id String, decision String, score Float64,
    reasons Array(String), model_version String, event_time String, decided_at String,
    schema_version UInt8
) ENGINE = Kafka SETTINGS
    kafka_broker_list = 'kafka:9092', kafka_topic_list = 'decisions.v1',
    kafka_group_name = 'clickhouse_decisions', kafka_format = 'JSONEachRow',
    kafka_flush_interval_ms = 500, kafka_handle_error_mode = 'stream';

CREATE MATERIALIZED VIEW fraud.mv_decisions TO fraud.decisions AS
SELECT * FROM (
    SELECT transaction_id, card_id, decision, score, reasons, model_version,
           parseDateTime64BestEffortOrNull(event_time, 3, 'UTC') AS event_time,
           parseDateTime64BestEffortOrNull(decided_at, 3, 'UTC') AS decided_at
    FROM fraud.kafka_decisions WHERE _error = ''
) WHERE transaction_id != '' AND event_time IS NOT NULL AND decided_at IS NOT NULL;

-- alerts.v1
CREATE TABLE fraud.alerts (
    alert_id String,
    transaction_id String,
    card_id String,
    rule LowCardinality(String),
    details String,
    event_time DateTime64(3, 'UTC'),
    created_at DateTime64(3, 'UTC'),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(created_at)
ORDER BY alert_id
TTL toDateTime(ingested_at) + INTERVAL 30 DAY;

CREATE TABLE fraud.kafka_alerts (
    alert_id String, transaction_id String, card_id String, rule String, details String,
    event_time String, created_at String, schema_version UInt8
) ENGINE = Kafka SETTINGS
    kafka_broker_list = 'kafka:9092', kafka_topic_list = 'alerts.v1',
    kafka_group_name = 'clickhouse_alerts', kafka_format = 'JSONEachRow',
    kafka_flush_interval_ms = 500, kafka_handle_error_mode = 'stream',
    input_format_json_read_objects_as_strings = 1;

CREATE MATERIALIZED VIEW fraud.mv_alerts TO fraud.alerts AS
SELECT * FROM (
    SELECT alert_id, transaction_id, card_id, rule, details,
           parseDateTime64BestEffortOrNull(event_time, 3, 'UTC') AS event_time,
           parseDateTime64BestEffortOrNull(created_at, 3, 'UTC') AS created_at
    FROM fraud.kafka_alerts WHERE _error = ''
) WHERE alert_id != '' AND event_time IS NOT NULL AND created_at IS NOT NULL;

-- labels.v1
CREATE TABLE fraud.labels (
    transaction_id String,
    card_id String,
    is_fraud Bool,
    event_time DateTime64(3, 'UTC'),
    label_time DateTime64(3, 'UTC'),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree
ORDER BY transaction_id
TTL toDateTime(ingested_at) + INTERVAL 30 DAY;

CREATE TABLE fraud.kafka_labels (
    transaction_id String, card_id String, is_fraud Bool, event_time String,
    label_time String, schema_version UInt8
) ENGINE = Kafka SETTINGS
    kafka_broker_list = 'kafka:9092', kafka_topic_list = 'labels.v1',
    kafka_group_name = 'clickhouse_labels', kafka_format = 'JSONEachRow',
    kafka_flush_interval_ms = 500, kafka_handle_error_mode = 'stream';

CREATE MATERIALIZED VIEW fraud.mv_labels TO fraud.labels AS
SELECT * FROM (
    SELECT transaction_id, card_id, is_fraud,
           parseDateTime64BestEffortOrNull(event_time, 3, 'UTC') AS event_time,
           parseDateTime64BestEffortOrNull(label_time, 3, 'UTC') AS label_time
    FROM fraud.kafka_labels WHERE _error = ''
) WHERE transaction_id != '' AND event_time IS NOT NULL AND label_time IS NOT NULL;

-- dlq.v1
CREATE TABLE fraud.dlq (
    source_topic LowCardinality(String),
    raw String,
    error String,
    failed_at DateTime64(3, 'UTC'),
    service LowCardinality(String),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = MergeTree
ORDER BY ingested_at
TTL toDateTime(ingested_at) + INTERVAL 30 DAY;

CREATE TABLE fraud.kafka_dlq (
    source_topic String, raw String, error String, failed_at String, service String,
    schema_version UInt8
) ENGINE = Kafka SETTINGS
    kafka_broker_list = 'kafka:9092', kafka_topic_list = 'dlq.v1',
    kafka_group_name = 'clickhouse_dlq', kafka_format = 'JSONEachRow',
    kafka_flush_interval_ms = 500, kafka_handle_error_mode = 'stream';

CREATE MATERIALIZED VIEW fraud.mv_dlq TO fraud.dlq AS
SELECT source_topic, raw, error,
       parseDateTime64BestEffortOrZero(failed_at, 3, 'UTC') AS failed_at, service
FROM fraud.kafka_dlq WHERE _error = '';

-- E2: decision latency. decisions.v1 carries no produced_at, so join on transaction_id;
-- max(produced_at) picks the latest replay when ids repeat across runs.
CREATE VIEW fraud.decision_latency AS
SELECT d.transaction_id AS transaction_id, d.decision AS decision, d.decided_at AS decided_at,
       t.produced_at AS produced_at,
       dateDiff('millisecond', t.produced_at, d.decided_at) AS latency_ms
FROM (SELECT * FROM fraud.decisions FINAL) AS d
INNER JOIN (
    SELECT transaction_id, max(produced_at) AS produced_at
    FROM fraud.transactions GROUP BY transaction_id
) AS t ON d.transaction_id = t.transaction_id;

-- Analytics path: time from send to queryable in ClickHouse.
CREATE VIEW fraud.visibility_latency AS
SELECT transaction_id, produced_at, ingested_at,
       dateDiff('millisecond', produced_at, ingested_at) AS latency_ms
FROM fraud.transactions;
