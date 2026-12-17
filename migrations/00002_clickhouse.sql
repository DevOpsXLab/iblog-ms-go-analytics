-- +goose Up
-- Views, reads and their rollups moved to ClickHouse (analytics database);
-- Postgres keeps only the authorship projection and the outbox.
DROP TABLE views;
DROP TABLE reads;
DROP TABLE post_daily;
DROP TABLE engagement_daily;
DROP TABLE processed_events;

-- +goose Down
CREATE TABLE views (
    post_id  BIGINT      NOT NULL,
    viewer   TEXT        NOT NULL,
    hour     TIMESTAMPTZ NOT NULL,
    user_id  BIGINT      NOT NULL DEFAULT 0,
    referrer TEXT        NOT NULL DEFAULT '',
    PRIMARY KEY (post_id, viewer, hour)
);
CREATE TABLE reads (
    post_id BIGINT NOT NULL,
    viewer  TEXT   NOT NULL,
    day     DATE   NOT NULL,
    user_id BIGINT NOT NULL DEFAULT 0,
    seconds INT    NOT NULL,
    PRIMARY KEY (post_id, viewer, day)
);
CREATE TABLE post_daily (
    post_id      BIGINT NOT NULL,
    day          DATE   NOT NULL,
    views        BIGINT NOT NULL,
    unique_views BIGINT NOT NULL,
    reads        BIGINT NOT NULL,
    read_seconds BIGINT NOT NULL,
    PRIMARY KEY (post_id, day)
);
CREATE TABLE engagement_daily (
    post_id  BIGINT NOT NULL,
    day      DATE   NOT NULL,
    likes    BIGINT NOT NULL DEFAULT 0,
    claps    BIGINT NOT NULL DEFAULT 0,
    comments BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (post_id, day)
);
CREATE TABLE processed_events (
    consumer     TEXT        NOT NULL,
    event_id     TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
