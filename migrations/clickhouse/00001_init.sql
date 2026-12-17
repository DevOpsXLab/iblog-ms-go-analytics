-- Every domain event from every context (tracking signals excepted: they
-- have their own tables below). Redelivered events share event_id and are
-- merged away; read with FINAL when exact counts matter.
CREATE TABLE events (
    event_id    String,
    event_type  LowCardinality(String),
    topic       LowCardinality(String),
    occurred_at DateTime64(3, 'UTC'),
    user_id     Int64,
    post_id     Int64,
    producer    LowCardinality(String),
    payload     String CODEC(ZSTD(3))
) ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (event_type, toDate(occurred_at), event_id);

-- Page views. A view counts once per viewer per hour, at query time, so
-- duplicates from redelivery never count.
CREATE TABLE views (
    post_id  Int64,
    at       DateTime('UTC'),
    viewer   String,
    user_id  Int64,
    referrer String
) ENGINE = MergeTree
PARTITION BY toYYYYMM(at)
ORDER BY (post_id, at);

-- Time on a post. The longest per viewer per day counts.
CREATE TABLE reads (
    post_id Int64,
    at      DateTime('UTC'),
    viewer  String,
    user_id Int64,
    seconds UInt32
) ENGINE = MergeTree
PARTITION BY toYYYYMM(at)
ORDER BY (post_id, at);

-- Likes, claps and comments as signed deltas, one row per event.
CREATE TABLE engagement (
    event_id String,
    post_id  Int64,
    at       DateTime('UTC'),
    likes    Int64,
    claps    Int64,
    comments Int64
) ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(at)
ORDER BY (post_id, event_id);
