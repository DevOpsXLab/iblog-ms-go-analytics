# analytics-service

The analytics warehouse: every domain event from every service lands in
ClickHouse, and the stats (per post, per author, trending, site-wide) are
computed from it at query time.

```sh
go run ./cmd/migrate up   # Postgres (goose) + ClickHouse
go run ./cmd/api
go run ./cmd/worker
```

Env: base env + `JWKS_URL` + `CLICKHOUSE_URL`
(`clickhouse://user:password@host:9000/analytics`; `migrate up` creates the
database).

## Data flow

- The api writes `analytics.track.v1` (views, reads) straight to Kafka. There
  is no outbox: losing a signal is fine, a slow page is not.
- The worker runs two consumer groups:
  - `analytics-warehouse` reads every event topic (`identity.user.v1`,
    `account.purge.v1`, `content.post.v1`, `publication.v1`, `engagement.v1`,
    `social.v1`, `moderation.v1`, `analytics.track.v1`, `media.asset.v1`).
    It writes each poll as one batch insert per table. A failed batch is
    retried with backoff, and offsets are committed only after a success.
  - `analytics` keeps the authorship projection (`post_refs` in Postgres,
    from `content.post.v1`) and handles purges.
- Postgres holds only `post_refs` and the outbox (purge acks).

## ClickHouse tables

All tables are in `migrations/clickhouse`.

- `events`: one row per domain event (ReplacingMergeTree on `event_id`). The
  payload is the event body as JSON, with personal fields removed: emails,
  IPs, secrets, tokens and codes.
- `views` and `reads`: the raw tracking signals.
- `engagement`: likes, claps and comments, stored as signed deltas with one
  row per event.

## Rules

- A view counts once per viewer (user, or anonymous session id) per hour.
  Authors' own views do not count. Duplicate deliveries never count, because
  this is computed at query time.
- A read is 30+ seconds on a post. For each reader the longest time per day
  counts, capped at 4 hours.
- Site stats also count sign-ups and first publications per day.
- Stats are visible to the post's author (or `admin`), for a range of up to
  one year.
- Purging a user:
  - As a reader, their rows keep counting under a viewer id hashed with a
    discarded salt.
  - Their own events and all rows about their posts are deleted.
  - Mutations run synchronously before the ack.

## Layout

Layout is DDD:

- `internal/domain`: `stats` has the `Posts` and `Warehouse` ports.
- `internal/application`.
- `internal/infrastructure`: `clickhouse`, `postgres`, `kafkax`, `outbox`, …
- `internal/interfaces`: `consumers`, `grpcapi`, `grpcx`.
- `internal/app`.

Contracts (`proto/` → `gen/`, `internal/infrastructure/topics`) come from the
`contracts` repo via `contracts/scripts/sync-proto.sh`. Do not edit those
here.
