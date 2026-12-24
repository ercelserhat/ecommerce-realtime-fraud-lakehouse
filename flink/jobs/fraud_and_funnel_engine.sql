SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'execution.checkpointing.interval' = '10s';
SET 'table.exec.source.idle-timeout' = '2s';
SET 'pipeline.name' = 'Ecommerce_Realtime_Funnel_And_Fraud_Engine';

CREATE TABLE kafka_ecommerce_events (
    event_id      STRING,
    user_id       STRING,
    event_type    STRING,
    category      STRING,
    city          STRING,
    order_status  STRING,
    amount        DECIMAL(12, 2),
    event_ts      TIMESTAMP(3),
    WATERMARK FOR event_ts AS event_ts - INTERVAL '3' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'ecommerce.events.v1',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-ecom-realtime-cg',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.timestamp-format.standard' = 'SQL',
    'json.ignore-parse-errors' = 'true'
);

CREATE TABLE pg_rt_funnel_revenue_10s (
    window_start    TIMESTAMP(3),
    window_end      TIMESTAMP(3),
    category        STRING,
    view_count      BIGINT,
    cart_count      BIGINT,
    purchase_count  BIGINT,
    gross_revenue   DECIMAL(14, 2),
    PRIMARY KEY (window_start, category) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres_dw:5432/__PG_DB__',
    'table-name' = 'rt_funnel_revenue_10s',
    'username' = '__PG_USER__',
    'password' = '__PG_PASS__',
    'sink.buffer-flush.max-rows' = '10',
    'sink.buffer-flush.interval' = '1s'
);

CREATE TABLE pg_rt_fraud_alerts (
    window_start     TIMESTAMP(3),
    window_end       TIMESTAMP(3),
    user_id          STRING,
    fraud_type       STRING,
    tx_count         BIGINT,
    distinct_cities  BIGINT,
    total_amount     DECIMAL(14, 2),
    PRIMARY KEY (window_start, window_end, user_id, fraud_type) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres_dw:5432/__PG_DB__',
    'table-name' = 'rt_fraud_alerts',
    'username' = '__PG_USER__',
    'password' = '__PG_PASS__',
    'sink.buffer-flush.max-rows' = '5',
    'sink.buffer-flush.interval' = '1s'
);

EXECUTE STATEMENT SET
BEGIN

-- 1. Motor: 10 Saniyelik Sabit Pencere (TUMBLE) -> Canlı Dönüşüm Hunisi & Ciro
INSERT INTO pg_rt_funnel_revenue_10s
SELECT
    window_start,
    window_end,
    category,
    SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END)                                    AS view_count,
    SUM(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END)                             AS cart_count,
    SUM(CASE WHEN event_type = 'purchase' AND order_status = 'completed' THEN 1 ELSE 0 END) AS purchase_count,
    SUM(
        CASE
            WHEN event_type = 'purchase' AND order_status = 'completed' AND amount > 0
            THEN amount
            ELSE CAST(0.00 AS DECIMAL(14, 2))
        END
    )                                                                                       AS gross_revenue
FROM TABLE(
    TUMBLE(TABLE kafka_ecommerce_events, DESCRIPTOR(event_ts), INTERVAL '10' SECOND)
)
GROUP BY window_start, window_end, category;

-- 2. Motor: 30 Saniyelik Kayan Pencere (HOP - Her 10 sn'de bir kayar) -> Çift Kurallı Fraud Yakalayıcı!
INSERT INTO pg_rt_fraud_alerts
SELECT
    window_start,
    window_end,
    user_id,
    CASE
        WHEN COUNT(DISTINCT city) >= 3 THEN 'IMPOSSIBLE_TRAVEL_MULTI_CITY'
        ELSE 'HIGH_VELOCITY_SPLIT_TX'
    END                  AS fraud_type,
    COUNT(*)             AS tx_count,
    COUNT(DISTINCT city) AS distinct_cities,
    SUM(amount)          AS total_amount
FROM TABLE(
    HOP(
        TABLE kafka_ecommerce_events,
        DESCRIPTOR(event_ts),
        INTERVAL '10' SECOND,
        INTERVAL '30' SECOND
    )
)
WHERE event_type = 'purchase'
  AND order_status = 'completed'
  AND amount > 0
GROUP BY window_start, window_end, user_id
HAVING (COUNT(DISTINCT city) >= 3 AND SUM(amount) >= 10000)
    OR (COUNT(*) >= 4 AND SUM(amount) >= 20000);

END;