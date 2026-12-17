// Package application holds the analytics context's use cases.
package application

import (
	"cmp"
	"context"
	"time"

	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/shared/ddd"
	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/shared/errs"
	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/stats"
)

// Tracker hands raw tracking signals to the pipeline (analytics.track.v1).
// It is fire-and-forget: tracking may lose a signal, it must never slow a page.
type Tracker interface {
	View(ctx context.Context, v stats.View)
	Read(ctx context.Context, r stats.Read)
	ClientEvent(ctx context.Context, e stats.ClientEvent)
}

type Service struct {
	Posts     stats.Posts
	Warehouse stats.Warehouse
	Tracker   Tracker
	Clock     ddd.Clock
}

// Caller is who asks for stats.
type Caller struct {
	UserID int64
	// Admin holds stats.read: any post's stats and site stats.
	Admin bool
}

func (s *Service) TrackView(ctx context.Context, userID, postID int64, sessionID, referrer string) error {
	if postID <= 0 {
		return errs.Invalid("analytics.post_required", "post is required")
	}
	viewer, err := stats.Viewer(userID, sessionID)
	if err != nil {
		return err
	}
	if len(referrer) > 512 {
		referrer = referrer[:512]
	}
	s.Tracker.View(ctx, stats.View{PostID: postID, UserID: userID, Viewer: viewer, Referrer: referrer, At: s.Clock.Now()})
	return nil
}

func (s *Service) TrackRead(ctx context.Context, userID, postID int64, sessionID string, seconds int) error {
	if postID <= 0 {
		return errs.Invalid("analytics.post_required", "post is required")
	}
	viewer, err := stats.Viewer(userID, sessionID)
	if err != nil {
		return err
	}
	s.Tracker.Read(ctx, stats.Read{PostID: postID, UserID: userID, Viewer: viewer, Seconds: stats.Clamp(seconds), At: s.Clock.Now()})
	return nil
}

// Ingest writes one consumed batch to the warehouse. Authors' visits to
// their own posts are dropped: authors do not inflate their own numbers.
func (s *Service) Ingest(ctx context.Context, b stats.Batch) error {
	if b.Empty() {
		return nil
	}
	ids := make([]int64, 0, len(b.Views)+len(b.Reads))
	for _, v := range b.Views {
		ids = append(ids, v.PostID)
	}
	for _, r := range b.Reads {
		ids = append(ids, r.PostID)
	}
	if len(ids) > 0 {
		authors, err := s.Posts.Authors(ctx, ids)
		if err != nil {
			return err
		}
		own := func(postID, userID int64) bool { return userID != 0 && authors[postID] == userID }
		views := b.Views[:0:0]
		for _, v := range b.Views {
			if !own(v.PostID, v.UserID) {
				views = append(views, v)
			}
		}
		reads := b.Reads[:0:0]
		for _, r := range b.Reads {
			if !own(r.PostID, r.UserID) {
				r.Seconds = stats.Clamp(r.Seconds)
				reads = append(reads, r)
			}
		}
		b.Views, b.Reads = views, reads
	}
	return s.Warehouse.Write(ctx, b)
}

func (s *Service) PostWritten(ctx context.Context, postID, authorID int64) error {
	return s.Posts.UpsertPost(ctx, postID, authorID)
}

// PostStats returns per-day stats for a post its author (or an admin) owns.
func (s *Service) PostStats(ctx context.Context, c Caller, postID int64, from, to string) ([]stats.Day, stats.Day, error) {
	start, end, err := stats.Range(from, to, s.Clock.Now())
	if err != nil {
		return nil, stats.Day{}, err
	}
	if !c.Admin {
		author, err := s.Posts.Author(ctx, postID)
		if err != nil {
			return nil, stats.Day{}, err
		}
		if author != c.UserID {
			return nil, stats.Day{}, errs.NotFound("analytics.post_not_found", "post not found")
		}
	}
	days, err := s.Warehouse.PostDays(ctx, postID, start, end)
	return days, sum(days), err
}

// AuthorStats returns totals per post across the caller's posts.
func (s *Service) AuthorStats(ctx context.Context, userID int64, from, to string) ([]stats.PostTotal, stats.Day, error) {
	start, end, err := stats.Range(from, to, s.Clock.Now())
	if err != nil {
		return nil, stats.Day{}, err
	}
	ids, err := s.Posts.PostsBy(ctx, userID)
	if err != nil || len(ids) == 0 {
		return nil, stats.Day{}, err
	}
	posts, err := s.Warehouse.PostTotals(ctx, ids, start, end)
	var total stats.Day
	for _, p := range posts {
		total.Add(p.Total)
	}
	return posts, total, err
}

// PurgeUser forgets the user in the warehouse first, then in Postgres, whose
// transaction also records the acknowledgement: a crash in between redoes
// both, and both are idempotent.
func (s *Service) PurgeUser(ctx context.Context, userID int64) error {
	posts, err := s.Posts.PostsBy(ctx, userID)
	if err != nil {
		return err
	}
	if err := s.Warehouse.Purge(ctx, userID, posts); err != nil {
		return err
	}
	return s.Posts.Forget(ctx, userID)
}

// Trending ranks posts by views over the last days (1-30).
func (s *Service) Trending(ctx context.Context, days, limit int) ([]stats.PostViews, error) {
	days, limit = min(max(days, 1), 30), min(max(cmp.Or(limit, 20), 1), 50)
	from := stats.Truncate(s.Clock.Now()).AddDate(0, 0, -(days - 1))
	return s.Warehouse.Trending(ctx, from, limit)
}

// SiteStats is the admin view of the whole site per day.
func (s *Service) SiteStats(ctx context.Context, c Caller, from, to string) ([]stats.Day, stats.Day, error) {
	if !c.Admin {
		return nil, stats.Day{}, errs.Forbidden("analytics.admin_only", "admins only")
	}
	start, end, err := stats.Range(from, to, s.Clock.Now())
	if err != nil {
		return nil, stats.Day{}, err
	}
	days, err := s.Warehouse.SiteDays(ctx, start, end)
	return days, sum(days), err
}

func sum(days []stats.Day) stats.Day {
	var t stats.Day
	for _, d := range days {
		t.Add(d)
	}
	return t
}

// SiteTotals is SiteStats over all time (since the warehouse began).
func (s *Service) SiteTotals(ctx context.Context, c Caller) (stats.Day, error) {
	if !c.Admin {
		return stats.Day{}, errs.Forbidden("analytics.admin_only", "admins only")
	}
	days, err := s.Warehouse.SiteDays(ctx, time.Unix(0, 0).UTC(), stats.Truncate(s.Clock.Now()))
	return sum(days), err
}

// MaxViewsBatch bounds PostViews.
const MaxViewsBatch = 100

// PostViews is public: all-time views for post cards.
func (s *Service) PostViews(ctx context.Context, ids []int64) (map[int64]int64, error) {
	if len(ids) > MaxViewsBatch {
		return nil, errs.Invalid("analytics.too_many_posts", "at most 100 posts")
	}
	return s.Warehouse.Views(ctx, ids)
}

// TrackClientEvent validates a browser event and hands it to the pipeline.
func (s *Service) TrackClientEvent(ctx context.Context, userID int64, e stats.ClientEvent) error {
	e.UserID = userID
	e.At = s.Clock.Now()
	e, err := stats.NewClientEvent(e)
	if err != nil {
		return err
	}
	s.Tracker.ClientEvent(ctx, e)
	return nil
}

// ProductReport is the product dashboard over the last days (1-365).
func (s *Service) ProductReport(ctx context.Context, c Caller, days int) (stats.Product, error) {
	if !c.Admin {
		return stats.Product{}, errs.Forbidden("analytics.admin_only", "admins only")
	}
	days = min(max(cmp.Or(days, 30), 1), 365)
	today := stats.Truncate(s.Clock.Now())
	p, err := s.Warehouse.Product(ctx, today.AddDate(0, 0, -(days-1)), today)
	p.Days = days
	return p, err
}
