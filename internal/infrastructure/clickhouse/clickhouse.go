// Package clickhouse is the analytics warehouse: every event as it happened,
// with the stats computed from it at query time.
package clickhouse

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io/fs"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/stats"
)

// Open connects to a clickhouse://user:password@host:9000/database URL.
func Open(ctx context.Context, url string) (driver.Conn, error) {
	opt, err := clickhouse.ParseDSN(url)
	if err != nil {
		return nil, fmt.Errorf("CLICKHOUSE_URL: %w", err)
	}
	conn, err := clickhouse.Open(opt)
	if err != nil {
		return nil, err
	}
	if err := conn.Ping(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

// Migrate creates the database named in url if needed and applies the
// migrations in files not applied yet.
func Migrate(ctx context.Context, url string, files fs.FS) error {
	opt, err := clickhouse.ParseDSN(url)
	if err != nil {
		return fmt.Errorf("CLICKHOUSE_URL: %w", err)
	}
	db := cmp.Or(opt.Auth.Database, "default")
	opt.Auth.Database = "default"
	boot, err := clickhouse.Open(opt)
	if err != nil {
		return err
	}
	err = boot.Exec(ctx, "CREATE DATABASE IF NOT EXISTS "+quote(db))
	_ = boot.Close()
	if err != nil {
		return err
	}
	opt.Auth.Database = db
	conn, err := clickhouse.Open(opt)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (name String, at DateTime DEFAULT now())
		ENGINE = MergeTree ORDER BY name`); err != nil {
		return err
	}
	names, err := fs.Glob(files, "*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, name := range names {
		var n uint64
		if err := conn.QueryRow(ctx, `SELECT count() FROM schema_migrations WHERE name = ?`, name).Scan(&n); err != nil {
			return err
		}
		if n > 0 {
			continue
		}
		body, err := fs.ReadFile(files, name)
		if err != nil {
			return err
		}
		for _, stmt := range strings.Split(string(body), ";\n") {
			if strings.TrimSpace(stripComments(stmt)) == "" {
				continue
			}
			if err := conn.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		if err := conn.Exec(ctx, `INSERT INTO schema_migrations (name) VALUES (?)`, name); err != nil {
			return err
		}
	}
	return nil
}

func quote(ident string) string { return "`" + strings.ReplaceAll(ident, "`", "") + "`" }

func stripComments(s string) string {
	var b strings.Builder
	for line := range strings.SplitSeq(s, "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "--") {
			b.WriteString(line)
		}
	}
	return b.String()
}

type Store struct{ Conn driver.Conn }

var _ stats.Warehouse = (*Store)(nil)

// Write sends each table's rows as one batch insert.
func (s *Store) Write(ctx context.Context, b stats.Batch) error {
	if len(b.Events) > 0 {
		if err := s.insert(ctx, "INSERT INTO events", len(b.Events), func(i int) []any {
			e := b.Events[i]
			return []any{e.ID, e.Type, e.Topic, e.At.UTC(), e.UserID, e.PostID, e.Producer, e.Payload}
		}); err != nil {
			return err
		}
	}
	if len(b.Views) > 0 {
		if err := s.insert(ctx, "INSERT INTO views", len(b.Views), func(i int) []any {
			v := b.Views[i]
			return []any{v.PostID, v.At.UTC(), v.Viewer, v.UserID, v.Referrer}
		}); err != nil {
			return err
		}
	}
	if len(b.Reads) > 0 {
		if err := s.insert(ctx, "INSERT INTO reads", len(b.Reads), func(i int) []any {
			r := b.Reads[i]
			return []any{r.PostID, r.At.UTC(), r.Viewer, r.UserID, uint32(stats.Clamp(r.Seconds))}
		}); err != nil {
			return err
		}
	}
	if len(b.Product) > 0 {
		if err := s.insert(ctx, "INSERT INTO product_events", len(b.Product), func(i int) []any {
			e := b.Product[i]
			return []any{e.ID, e.At.UTC(), e.Name, e.Visitor, e.UserID, e.Path, e.PostID, uint32(e.Value), e.Lang, e.Referrer}
		}); err != nil {
			return err
		}
	}
	if len(b.Engagement) > 0 {
		return s.insert(ctx, "INSERT INTO engagement", len(b.Engagement), func(i int) []any {
			e := b.Engagement[i]
			return []any{e.EventID, e.PostID, e.At.UTC(), e.Likes, e.Claps, e.Comments}
		})
	}
	return nil
}

func (s *Store) insert(ctx context.Context, query string, n int, row func(int) []any) error {
	batch, err := s.Conn.PrepareBatch(ctx, query)
	if err != nil {
		return err
	}
	defer batch.Abort() //nolint:errcheck // no-op after Send
	for i := range n {
		if err := batch.Append(row(i)...); err != nil {
			return err
		}
	}
	return batch.Send()
}

// The three sources of a Day, grouped by a key expression: a day number
// (toInt64(toDate(at))) or post_id. filter is appended to each WHERE. Each
// returns the key and three Int64 columns.
const (
	trafficQ = `SELECT %[1]s AS k, toInt64(uniqExact(viewer, toStartOfHour(at))), toInt64(uniqExact(viewer)), toInt64(0)
		FROM views WHERE at >= ? AND at < ? %[2]s GROUP BY k`
	readsQ = `SELECT k, toInt64(countIf(s >= ?)), toInt64(sum(s)), toInt64(0) FROM (
			SELECT %[1]s AS k, post_id, toDate(at) AS d, viewer, max(seconds) AS s
			FROM reads WHERE at >= ? AND at < ? %[2]s GROUP BY k, post_id, d, viewer
		) GROUP BY k`
	engagementQ = `SELECT %[1]s AS k, sum(likes), sum(claps), sum(comments)
		FROM engagement FINAL WHERE at >= ? AND at < ? %[2]s GROUP BY k`
	byDay  = "toInt64(toDate(at))"
	byPost = "post_id"
)

// days collects the three sources into one Day per key.
func (s *Store) days(ctx context.Context, key, filter string, from, to time.Time, args ...any) (map[int64]*stats.Day, error) {
	end := to.AddDate(0, 0, 1) // to is inclusive
	out := map[int64]*stats.Day{}
	for _, q := range []struct {
		query string
		pre   []any
		set   func(d *stats.Day, a, b, c int64)
	}{
		{trafficQ, nil, func(d *stats.Day, v, u, _ int64) { d.Views, d.Unique = v, u }},
		{readsQ, []any{stats.ReadThreshold}, func(d *stats.Day, r, sec, _ int64) { d.Reads, d.ReadSeconds = r, sec }},
		{engagementQ, nil, func(d *stats.Day, l, c, m int64) { d.Likes, d.Claps, d.Comments = l, c, m }},
	} {
		rows, err := s.Conn.Query(ctx, fmt.Sprintf(q.query, key, filter), append(append(q.pre, from, end), args...)...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var k, a, b, c int64
			if err := rows.Scan(&k, &a, &b, &c); err != nil {
				rows.Close()
				return nil, err
			}
			if out[k] == nil {
				out[k] = &stats.Day{}
			}
			q.set(out[k], a, b, c)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func dayList(m map[int64]*stats.Day) []stats.Day {
	out := make([]stats.Day, 0, len(m))
	for k, d := range m {
		d.Day = time.Unix(k*86400, 0).UTC()
		out = append(out, *d)
	}
	slices.SortFunc(out, func(a, b stats.Day) int { return a.Day.Compare(b.Day) })
	return out
}

func (s *Store) PostDays(ctx context.Context, postID int64, from, to time.Time) ([]stats.Day, error) {
	m, err := s.days(ctx, byDay, "AND post_id = ?", from, to, postID)
	if err != nil {
		return nil, err
	}
	return dayList(m), nil
}

func (s *Store) PostTotals(ctx context.Context, ids []int64, from, to time.Time) ([]stats.PostTotal, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	m, err := s.days(ctx, byPost, "AND post_id IN ?", from, to, ids)
	if err != nil {
		return nil, err
	}
	out := make([]stats.PostTotal, 0, len(m))
	for id, d := range m {
		out = append(out, stats.PostTotal{PostID: id, Total: *d})
	}
	slices.SortFunc(out, func(a, b stats.PostTotal) int {
		return cmp.Or(cmp.Compare(b.Total.Views, a.Total.Views), cmp.Compare(a.PostID, b.PostID))
	})
	return out, nil
}

func (s *Store) Trending(ctx context.Context, from time.Time, limit int) ([]stats.PostViews, error) {
	rows, err := s.Conn.Query(ctx, `SELECT post_id, toInt64(uniqExact(viewer, toStartOfHour(at))) AS v FROM views
		WHERE at >= ? GROUP BY post_id ORDER BY v DESC, post_id DESC LIMIT ?`, from, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []stats.PostViews
	for rows.Next() {
		var p stats.PostViews
		if err := rows.Scan(&p.PostID, &p.Views); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) Views(ctx context.Context, ids []int64) (map[int64]int64, error) {
	out := make(map[int64]int64, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := s.Conn.Query(ctx, `SELECT post_id, toInt64(uniqExact(viewer, toStartOfHour(at))) FROM views
		WHERE post_id IN ? GROUP BY post_id`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, n int64
		if err := rows.Scan(&id, &n); err != nil {
			return nil, err
		}
		out[id] = n
	}
	return out, rows.Err()
}

func (s *Store) SiteDays(ctx context.Context, from, to time.Time) ([]stats.Day, error) {
	m, err := s.days(ctx, byDay, "", from, to)
	if err != nil {
		return nil, err
	}
	// Sign-ups, and posts on the day they were first published.
	rows, err := s.Conn.Query(ctx, `SELECT toInt64(toDate(t)) AS k, toInt64(countIf(kind = 'u')), toInt64(countIf(kind = 'p')) FROM (
			SELECT 'u' AS kind, occurred_at AS t FROM events FINAL WHERE event_type = 'identity.user.registered'
			UNION ALL
			SELECT 'p', min(occurred_at) FROM events FINAL WHERE event_type = 'content.post.published' GROUP BY post_id
		) WHERE t >= ? AND t < ? GROUP BY k`, from, to.AddDate(0, 0, 1))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var k, u, p int64
		if err := rows.Scan(&k, &u, &p); err != nil {
			return nil, err
		}
		if m[k] == nil {
			m[k] = &stats.Day{}
		}
		m[k].NewUsers, m[k].NewPosts = u, p
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return dayList(m), nil
}

// Purge forgets userID. As a reader their rows keep counting under a viewer
// id hashed with a salt that is thrown away, so the same visits still dedupe
// but nobody can tie them back. Their own events and every row about their
// posts are deleted. Mutations run synchronously, so the acknowledgement
// that follows is true.
func (s *Store) Purge(ctx context.Context, userID int64, posts []int64) error {
	salt := make([]byte, 16)
	_, _ = rand.Read(salt)
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"mutations_sync": 2}))
	stmts := []struct {
		q    string
		args []any
	}{
		{`ALTER TABLE views UPDATE viewer = concat('p:', hex(SHA256(concat(viewer, ?)))), user_id = 0, referrer = '' WHERE user_id = ?`,
			[]any{hex.EncodeToString(salt), userID}},
		{`ALTER TABLE reads UPDATE viewer = concat('p:', hex(SHA256(concat(viewer, ?)))), user_id = 0 WHERE user_id = ?`,
			[]any{hex.EncodeToString(salt), userID}},
		{`DELETE FROM events WHERE user_id = ?`, []any{userID}},
		{`ALTER TABLE product_events UPDATE visitor = concat('p:', hex(SHA256(concat(visitor, ?)))), user_id = 0, referrer = '' WHERE user_id = ?`,
			[]any{hex.EncodeToString(salt), userID}},
	}
	if len(posts) > 0 {
		for _, t := range []string{"views", "reads", "engagement", "events"} {
			stmts = append(stmts, struct {
				q    string
				args []any
			}{"DELETE FROM " + t + " WHERE post_id IN ?", []any{posts}})
		}
	}
	for _, st := range stmts {
		if err := s.Conn.Exec(ctx, st.q, st.args...); err != nil {
			return err
		}
	}
	return nil
}

// who identifies a product visitor: the user when signed in, else the
// browser's visitor id (the monolith's COALESCE('u' || user_id, visitor)).
const who = "if(user_id > 0, concat('u', toString(user_id)), visitor)"

func (s *Store) Product(ctx context.Context, since, today time.Time) (stats.Product, error) {
	var p stats.Product
	end := today.AddDate(0, 0, 1)
	series := func(q string, args ...any) ([]stats.DayCount, error) {
		rows, err := s.Conn.Query(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		got := map[int64]int64{}
		for rows.Next() {
			var k, n int64
			if err := rows.Scan(&k, &n); err != nil {
				return nil, err
			}
			got[k] = n
		}
		var out []stats.DayCount
		for d := since; d.Before(end); d = d.AddDate(0, 0, 1) {
			out = append(out, stats.DayCount{Day: d, Count: got[d.Unix()/86400]})
		}
		return out, rows.Err()
	}
	counts := func(q string, args ...any) ([]stats.KeyCount, error) {
		rows, err := s.Conn.Query(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []stats.KeyCount
		for rows.Next() {
			var k stats.KeyCount
			if err := rows.Scan(&k.Key, &k.Count); err != nil {
				return nil, err
			}
			out = append(out, k)
		}
		return out, rows.Err()
	}
	var err error
	if p.DAU, err = series(`SELECT toInt64(toDate(at)), toInt64(uniqExact(`+who+`)) FROM product_events FINAL
		WHERE at >= ? AND at < ? GROUP BY 1`, since, end); err != nil {
		return p, err
	}
	if p.Signups, err = series(`SELECT toInt64(toDate(occurred_at)), toInt64(count()) FROM events FINAL
		WHERE event_type = 'identity.user.registered' AND occurred_at >= ? AND occurred_at < ? GROUP BY 1`, since, end); err != nil {
		return p, err
	}
	if err := s.Conn.QueryRow(ctx, `SELECT
			toInt64(uniqExactIf(`+who+`, at >= ? - INTERVAL 7 DAY)),
			toInt64(uniqExactIf(`+who+`, at >= ? - INTERVAL 30 DAY)),
			toFloat64(ifNotFinite(avgIf(value, name = 'read_time' AND at >= ?), 0)),
			toFloat64(sumIf(value, name = 'read_time' AND at >= ?)) / 3600
		FROM product_events FINAL WHERE at >= least(?, ? - INTERVAL 30 DAY)`,
		end, end, since, since, since, end).Scan(&p.WAU, &p.MAU, &p.AvgReadSeconds, &p.ReadHours); err != nil {
		return p, err
	}

	// Funnel: visitors, saw the signup form, signed up, published a story.
	var visitors, opened int64
	if err := s.Conn.QueryRow(ctx, `SELECT toInt64(uniqExactIf(visitor, name = 'page_view')), toInt64(uniqExactIf(visitor, name = 'signup_open'))
		FROM product_events FINAL WHERE at >= ? AND at < ?`, since, end).Scan(&visitors, &opened); err != nil {
		return p, err
	}
	var signed, published int64
	if err := s.Conn.QueryRow(ctx, `SELECT toInt64(count()), toInt64(countIf(user_id IN (
			SELECT user_id FROM events FINAL WHERE event_type = 'content.post.published')))
		FROM (SELECT DISTINCT user_id FROM events FINAL
			WHERE event_type = 'identity.user.registered' AND occurred_at >= ? AND occurred_at < ?)`, since, end).Scan(&signed, &published); err != nil {
		return p, err
	}
	p.Funnel = []stats.KeyCount{{Key: "visit", Count: visitors}, {Key: "signup_open", Count: opened},
		{Key: "signup", Count: signed}, {Key: "first_publish", Count: published}}

	// Retention: of users who signed up in the window and are old enough to
	// measure, the share active exactly N days after signup.
	var n1, k1, n7, k7, n30, k30 int64
	if err := s.Conn.QueryRow(ctx, `WITH c AS (
			SELECT user_id AS id, toDate(min(occurred_at)) AS d FROM events FINAL
			WHERE event_type = 'identity.user.registered' AND occurred_at >= ? AND occurred_at < ? GROUP BY user_id),
		a AS (SELECT DISTINCT user_id, toDate(at) AS d FROM product_events FINAL WHERE user_id > 0 AND at >= ?)
		SELECT toInt64(count()),
			toInt64(countIf(c.d + 1 <= ?)), toInt64(countIf(c.d + 1 <= ? AND (c.id, c.d + 1) IN (SELECT user_id, d FROM a))),
			toInt64(countIf(c.d + 7 <= ?)), toInt64(countIf(c.d + 7 <= ? AND (c.id, c.d + 7) IN (SELECT user_id, d FROM a))),
			toInt64(countIf(c.d + 30 <= ?)), toInt64(countIf(c.d + 30 <= ? AND (c.id, c.d + 30) IN (SELECT user_id, d FROM a)))
		FROM c`, since, end, since, today, today, today, today, today, today).Scan(&p.Cohort, &n1, &k1, &n7, &k7, &n30, &k30); err != nil {
		return p, err
	}
	share := func(k, n int64) float64 {
		if n == 0 {
			return 0
		}
		return float64(k) / float64(n)
	}
	p.D1, p.D7, p.D30 = share(k1, n1), share(k7, n7), share(k30, n30)

	if p.TopPaths, err = counts(`SELECT path, toInt64(uniqExact(`+who+`)) AS n FROM product_events FINAL
		WHERE name = 'page_view' AND at >= ? AND at < ? GROUP BY path ORDER BY n DESC, path LIMIT 20`, since, end); err != nil {
		return p, err
	}
	p.Languages, err = counts(`SELECT if(lang = '', '?', toString(lang)) AS l, toInt64(uniqExact(`+who+`)) AS n FROM product_events FINAL
		WHERE name = 'page_view' AND at >= ? AND at < ? GROUP BY l ORDER BY n DESC, l LIMIT 10`, since, end)
	return p, err
}
