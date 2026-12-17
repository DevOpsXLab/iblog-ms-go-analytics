-- +goose Up
-- Raw signals, kept RetentionDays after rollup.
CREATE TABLE views (
    post_id  BIGINT      NOT NULL,
    viewer   TEXT        NOT NULL,
    hour     TIMESTAMPTZ NOT NULL,
    user_id  BIGINT      NOT NULL DEFAULT 0,
    referrer TEXT        NOT NULL DEFAULT '',
    PRIMARY KEY (post_id, viewer, hour)
);
CREATE INDEX views_hour_idx ON views (hour);
CREATE INDEX views_user_idx ON views (user_id) WHERE user_id <> 0;

CREATE TABLE reads (
    post_id BIGINT NOT NULL,
    viewer  TEXT   NOT NULL,
    day     DATE   NOT NULL,
    user_id BIGINT NOT NULL DEFAULT 0,
    seconds INT    NOT NULL,
    PRIMARY KEY (post_id, viewer, day)
);
CREATE INDEX reads_day_idx ON reads (day);
CREATE INDEX reads_user_idx ON reads (user_id) WHERE user_id <> 0;

-- Rolled up from views/reads by analytics.rollup.cmd.v1.
CREATE TABLE post_daily (
    post_id      BIGINT NOT NULL,
    day          DATE   NOT NULL,
    views        BIGINT NOT NULL,
    unique_views BIGINT NOT NULL,
    reads        BIGINT NOT NULL,
    read_seconds BIGINT NOT NULL,
    PRIMARY KEY (post_id, day)
);

-- Counted from engagement.v1 as it arrives.
CREATE TABLE engagement_daily (
    post_id  BIGINT NOT NULL,
    day      DATE   NOT NULL,
    likes    BIGINT NOT NULL DEFAULT 0,
    claps    BIGINT NOT NULL DEFAULT 0,
    comments BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (post_id, day)
);

-- Who wrote what (from content.post.v1).
CREATE TABLE post_refs (
    id        BIGINT PRIMARY KEY,
    author_id BIGINT NOT NULL
);
CREATE INDEX post_refs_author_idx ON post_refs (author_id);

CREATE TABLE processed_events (
    consumer     TEXT        NOT NULL,
    event_id     TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

CREATE TABLE outbox (
    id           UUID PRIMARY KEY,
    topic        TEXT        NOT NULL,
    key          TEXT        NOT NULL,
    payload      BYTEA       NOT NULL,
    event_type   TEXT        NOT NULL,
    trace_parent TEXT        NOT NULL DEFAULT '',
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX outbox_available_idx ON outbox (available_at);

-- +goose Down
DROP TABLE outbox;
DROP TABLE processed_events;
DROP TABLE post_refs;
DROP TABLE engagement_daily;
DROP TABLE post_daily;
DROP TABLE reads;
DROP TABLE views;
