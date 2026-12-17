package postgres

import (
	"context"
	"slices"
	"testing"

	"github.com/iBlog/iblog-ms-go-analytics/internal/testkit"
	"github.com/iBlog/iblog-ms-go-analytics/migrations"
)

func TestPosts(t *testing.T) {
	pool := testkit.Postgres(t, migrations.FS)
	ctx := context.Background()
	s := &Store{Pool: pool}
	_ = s.UpsertPost(ctx, 10, 9)
	_ = s.UpsertPost(ctx, 11, 9)
	_ = s.UpsertPost(ctx, 12, 8)
	if a, _ := s.Author(ctx, 10); a != 9 {
		t.Fatalf("author = %d", a)
	}
	if a, err := s.Author(ctx, 99); a != 0 || err != nil {
		t.Fatalf("unknown = %d %v", a, err)
	}
	if m, _ := s.Authors(ctx, []int64{10, 12, 99}); len(m) != 2 || m[12] != 8 {
		t.Fatalf("authors = %v", m)
	}
	if ids, _ := s.PostsBy(ctx, 9); !slices.Equal(ids, []int64{10, 11}) {
		t.Fatalf("posts = %v", ids)
	}
	if err := s.Forget(ctx, 9); err != nil {
		t.Fatal(err)
	}
	if ids, _ := s.PostsBy(ctx, 9); len(ids) != 0 {
		t.Fatalf("kept = %v", ids)
	}
	if c := testkit.Count(t, pool, `SELECT count(*) FROM outbox WHERE topic='account.purge.v1'`); c != 1 {
		t.Fatalf("acks = %d", c)
	}
}
