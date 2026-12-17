package clickhouse

import (
	"context"
	"testing"
	"time"

	"github.com/iBlog/iblog-ms-go-analytics/internal/application"
	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/shared/errs"
	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/stats"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/postgres"
	"github.com/iBlog/iblog-ms-go-analytics/internal/testkit"
	"github.com/iBlog/iblog-ms-go-analytics/migrations"
	chmigrations "github.com/iBlog/iblog-ms-go-analytics/migrations/clickhouse"
)

type clock struct{ t time.Time }

func (c clock) Now() time.Time { return c.t }

func TestWarehouseFlow(t *testing.T) {
	pool := testkit.Postgres(t, migrations.FS)
	url := testkit.ClickHouse(t, chmigrations.FS, Migrate)
	ctx := context.Background()
	if err := Migrate(ctx, url, chmigrations.FS); err != nil { // second run is a no-op
		t.Fatal(err)
	}
	conn, err := Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	now := time.Date(2026, 10, 6, 12, 30, 0, 0, time.UTC)
	svc := &application.Service{Posts: &postgres.Store{Pool: pool}, Warehouse: &Store{Conn: conn}, Clock: clock{now}}
	_ = svc.PostWritten(ctx, 10, 9)

	viewer := func(uid int64, sess string) string { v, _ := stats.Viewer(uid, sess); return v }
	b := stats.Batch{
		Views: []stats.View{
			{PostID: 10, UserID: 1, Viewer: viewer(1, ""), At: now},
			{PostID: 10, UserID: 1, Viewer: viewer(1, ""), At: now.Add(10 * time.Minute)}, // same hour
			{PostID: 10, UserID: 1, Viewer: viewer(1, ""), At: now.Add(time.Hour)},        // next hour counts
			{PostID: 10, Viewer: viewer(0, "abc"), At: now},
			{PostID: 10, UserID: 9, Viewer: viewer(9, ""), At: now}, // author: dropped
		},
		Reads: []stats.Read{
			{PostID: 10, UserID: 1, Viewer: viewer(1, ""), Seconds: 20, At: now},
			{PostID: 10, UserID: 1, Viewer: viewer(1, ""), Seconds: 90, At: now}, // longest counts
			{PostID: 10, Viewer: viewer(0, "abc"), Seconds: 5, At: now},
		},
		Engagement: []stats.Engagement{
			{EventID: "e1", PostID: 10, At: now, Likes: 1},
			{EventID: "e2", PostID: 10, At: now, Claps: 7},
		},
		Events: []stats.Event{
			{ID: "u1", Type: "identity.user.registered", Topic: "identity.user.v1", At: now, UserID: 1, Payload: "{}"},
			{ID: "p1", Type: "content.post.published", Topic: "content.post.v1", At: now, UserID: 9, PostID: 10, Payload: "{}"},
			{ID: "p2", Type: "content.post.published", Topic: "content.post.v1", At: now.Add(time.Hour), UserID: 9, PostID: 10, Payload: "{}"}, // republish
		},
	}
	ev := func(name, visitor string, uid int64, path string, value int) stats.ClientEvent {
		e, err := stats.NewClientEvent(stats.ClientEvent{ID: name + visitor + path, Name: name, Visitor: visitor, UserID: uid, Path: path, PostID: 10, Value: value, Lang: "uz", At: now})
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	b.Product = []stats.ClientEvent{
		ev("page_view", "visitor-1", 0, "/", 0), ev("page_view", "visitor-2", 0, "/p/x", 0), ev("page_view", "visitor-3", 1, "/", 0),
		ev("signup_open", "visitor-1", 0, "/", 0), ev("read_time", "visitor-3", 1, "/p/x", 120),
	}
	if err := svc.Ingest(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err := svc.Ingest(ctx, b); err != nil { // redelivery
		t.Fatal(err)
	}

	days, total, err := svc.PostStats(ctx, application.Caller{UserID: 9}, 10, "", "")
	if err != nil || len(days) != 1 {
		t.Fatalf("days = %v %v", days, err)
	}
	want := stats.Day{Views: 3, Unique: 2, Reads: 1, ReadSeconds: 95, Likes: 1, Claps: 7}
	if total != want {
		t.Fatalf("total = %+v, want %+v", total, want)
	}
	if days[0].Day != stats.Truncate(now) {
		t.Fatalf("day = %v", days[0].Day)
	}
	if _, _, err := svc.PostStats(ctx, application.Caller{UserID: 2}, 10, "", ""); !errs.Is(err, "analytics.post_not_found") {
		t.Fatalf("stranger saw stats: %v", err)
	}
	posts, _, _ := svc.AuthorStats(ctx, 9, "", "")
	if len(posts) != 1 || posts[0].Total.Views != 3 {
		t.Fatalf("author totals = %+v", posts)
	}
	if v, err := svc.PostViews(ctx, []int64{10, 11}); err != nil || len(v) != 1 || v[10] != 3 {
		t.Fatalf("views = %v %v", v, err)
	}
	if tr, _ := svc.Trending(ctx, 7, 5); len(tr) != 1 || tr[0].PostID != 10 || tr[0].Views != 3 {
		t.Fatalf("trending = %+v", tr)
	}
	if _, _, err := svc.SiteStats(ctx, application.Caller{UserID: 1}, "", ""); !errs.Is(err, "analytics.admin_only") {
		t.Fatalf("non-admin site stats: %v", err)
	}
	_, site, err := svc.SiteStats(ctx, application.Caller{UserID: 1, Admin: true}, "", "")
	if err != nil || site.Claps != 7 || site.NewUsers != 1 || site.NewPosts != 1 {
		t.Fatalf("site = %+v %v", site, err)
	}
	if all, err := svc.SiteTotals(ctx, application.Caller{Admin: true}); err != nil || all != site {
		t.Fatalf("totals = %+v %v", all, err)
	}

	prod, err := svc.ProductReport(ctx, application.Caller{Admin: true}, 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(prod.DAU) != 7 || prod.DAU[6].Count != 3 || prod.WAU != 3 || prod.Signups[6].Count != 1 {
		t.Fatalf("dau/signups = %+v %d %+v", prod.DAU, prod.WAU, prod.Signups)
	}
	if prod.AvgReadSeconds != 120 || prod.Cohort != 1 || prod.TopPaths[0].Key != "/" || prod.TopPaths[0].Count != 2 || prod.Languages[0].Key != "uz" {
		t.Fatalf("report = %+v", prod)
	}
	if f := prod.Funnel; f[0].Count != 3 || f[1].Count != 1 || f[2].Count != 1 || f[3].Count != 0 {
		t.Fatalf("funnel = %+v", f)
	}
	if _, err := svc.ProductReport(ctx, application.Caller{UserID: 1}, 7); !errs.Is(err, "analytics.admin_only") {
		t.Fatalf("non-admin report: %v", err)
	}

	// Purge reader 1: their visits still count, anonymously.
	if err := svc.PurgeUser(ctx, 1); err != nil {
		t.Fatal(err)
	}
	var n uint64
	_ = conn.QueryRow(ctx, `SELECT count() FROM views WHERE user_id = 1 OR viewer = 'u:1'`).Scan(&n)
	if n != 0 {
		t.Fatalf("reader rows = %d", n)
	}
	if _, total, _ := svc.PostStats(ctx, application.Caller{Admin: true}, 10, "", ""); total.Views != 3 || total.Unique != 2 {
		t.Fatalf("after reader purge = %+v", total)
	}
	_ = conn.QueryRow(ctx, `SELECT count() FROM events WHERE user_id = 1`).Scan(&n)
	if n != 0 {
		t.Fatalf("reader events = %d", n)
	}
	// Purge author 9: their posts' stats are gone.
	if err := svc.PurgeUser(ctx, 9); err != nil {
		t.Fatal(err)
	}
	if _, total, _ := svc.PostStats(ctx, application.Caller{Admin: true}, 10, "", ""); total != (stats.Day{}) {
		t.Fatalf("author stats kept: %+v", total)
	}
}
