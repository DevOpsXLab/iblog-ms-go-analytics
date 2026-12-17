-- Product analytics from browsers (consented visitors only): page views by
-- path, read time and the signup form being shown. Kept 400 days.
-- Redelivered or re-imported rows share event_id and are merged away.
CREATE TABLE product_events (
    event_id String,
    at       DateTime('UTC'),
    name     LowCardinality(String),
    visitor  String,
    user_id  Int64,
    path     String,
    post_id  Int64,
    value    UInt32,
    lang     LowCardinality(String),
    referrer String
) ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(at)
ORDER BY (name, toDate(at), event_id)
TTL at + INTERVAL 400 DAY;
