-- Real-time execution quality: each fill's slippage against the VWAP of its product-minute, seconds after the
-- fill, from the same Kafka topics the lakehouse lands.
--
--   coinbase.trades.raw ──► 1-minute VWAP (event-time tumbling window) ─┐
--   trading.public.fills ─┐                                              ├─► trading.fills.slippage (upsert, by fill_id)
--   trading.public.orders ┴─► fill + order (changelog join) ─────────────┘
--
-- Same semantics as the batch product (lakehouse/trading_gold.py): a trade counts once however often the feed
-- replays it, left joins keep a fill without its order or bar (with nulls), slippage in double, side-adjusted. The stream is provisional: a late bar or order updates
-- the fill's row (upsert), but a trade arriving after its window closed is dropped here and only the batch
-- recomputes it. gold.fills_execution, audited, stays the truth; the stream is for watching, not reporting.

SET 'pipeline.name' = 'realtime_slippage';
SET 'table.local-time-zone' = 'UTC';
-- Regular joins keep every row they have seen; an order or fill older than this cannot join anymore.
SET 'table.exec.state.ttl' = '2 h';
SET 'execution.checkpointing.interval' = '10 s';

CREATE TABLE market_trades (
    product_id STRING,
    trade_id   BIGINT,
    price      STRING, -- Coinbase sends numbers as JSON strings
    size       STRING,
    `time`     STRING,
    -- Coinbase sends ISO-8601 in UTC with 0-6 fractional digits; CAST accepts any of them.
    traded_at AS CAST(REPLACE(REPLACE(`time`, 'T', ' '), 'Z', '') AS TIMESTAMP(3)),
    WATERMARK FOR traded_at AS traded_at - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'coinbase.trades.raw',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
    'properties.group.id' = 'realtime-slippage',
    'scan.startup.mode' = 'earliest-offset',
    -- Two products over three partitions: one partition is always empty and would hold the watermark forever.
    'scan.watermark.idle-timeout' = '10 s',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- Debezium envelopes (JSON without schemas): the format turns them into a changelog, so an update or delete at
-- the source retracts and re-emits downstream. That needs full before-images (REPLICA IDENTITY FULL, set in
-- trading/schema.sql). Tombstones (null values) are skipped. A parse error fails the job: the producer is a
-- machine, so a message it cannot read means a format change, not noise to drop.
CREATE TABLE fills (
    fill_id   BIGINT,
    order_id  BIGINT,
    price     STRING,
    quantity  STRING,
    fee       STRING,
    filled_at STRING,
    PRIMARY KEY (fill_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'trading.public.fills',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
    'properties.group.id' = 'realtime-slippage',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-json',
    'debezium-json.ignore-parse-errors' = 'false'
);

CREATE TABLE orders (
    order_id    BIGINT,
    account_id  BIGINT,
    product_id  STRING,
    side        STRING,
    quantity    STRING,
    limit_price STRING,
    status      STRING,
    created_at  STRING,
    updated_at  STRING,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'trading.public.orders',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
    'properties.group.id' = 'realtime-slippage',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-json',
    'debezium-json.ignore-parse-errors' = 'false'
);

CREATE TABLE fills_slippage (
    fill_id      BIGINT,
    order_id     BIGINT,
    product_id   STRING,
    side         STRING,
    price        DECIMAL(28, 10),
    filled_at    TIMESTAMP(6),
    bar_vwap     DOUBLE,
    slippage_bps DOUBLE,
    PRIMARY KEY (fill_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'trading.fills.slippage',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
    'key.format' = 'json',
    'value.format' = 'json',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

-- A reconnect replays the last trade (type last_match), so first collapse each trade_id within its minute, then
-- aggregate the minute: a cascading window, where the second level runs on the first level's window_time.
CREATE TEMPORARY VIEW trades_once AS
SELECT product_id, window_time AS traded_at,
       MAX(CAST(price AS DECIMAL(28, 10))) AS price, MAX(CAST(size AS DECIMAL(28, 10))) AS size
FROM TABLE(TUMBLE(TABLE market_trades, DESCRIPTOR(traded_at), INTERVAL '1' MINUTE))
WHERE price IS NOT NULL AND size IS NOT NULL
GROUP BY product_id, trade_id, window_start, window_end, window_time;

CREATE TEMPORARY VIEW bars AS
SELECT product_id, window_start, window_end,
       CAST(SUM(price * size) AS DOUBLE) / CAST(SUM(size) AS DOUBLE) AS vwap
FROM TABLE(TUMBLE(TABLE trades_once, DESCRIPTOR(traded_at), INTERVAL '1' MINUTE))
GROUP BY product_id, window_start, window_end;

CREATE TEMPORARY VIEW fills_typed AS
SELECT fill_id, order_id, price, filled_at, CAST(FLOOR(filled_at TO MINUTE) AS TIMESTAMP(3)) AS `minute`
FROM (
    SELECT fill_id, order_id, CAST(price AS DECIMAL(28, 10)) AS price,
           CAST(REPLACE(REPLACE(filled_at, 'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS filled_at
    FROM fills
);

INSERT INTO fills_slippage
SELECT f.fill_id, f.order_id, o.product_id, o.side, f.price, f.filled_at, b.vwap,
       CASE WHEN o.side = 'buy' THEN 1 ELSE -1 END
         * (CAST(f.price AS DOUBLE) - b.vwap) / b.vwap * 10000 AS slippage_bps
FROM fills_typed AS f
LEFT JOIN orders AS o ON f.order_id = o.order_id
-- Joining on the bars' whole unique key (product, window_start, window_end) proves a fill matches one bar at most.
LEFT JOIN bars AS b
  ON b.product_id = o.product_id AND b.window_start = f.`minute` AND b.window_end = f.`minute` + INTERVAL '1' MINUTE
-- The joins shuffle by order_id and product, not fill_id, so one fill's changes can reach the sink out of order
-- from different subtasks. Deduplicating at the sink restores per-fill order (state bounded by the TTL above).
ON CONFLICT DO DEDUPLICATE;
