// Package stats is the analytics context's domain: which tracking signals
// count, how a viewer is identified, the shape of daily post stats, and the
// two stores behind them (authorship in Postgres, events in ClickHouse).
package stats

import (
	"context"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/shared/errs"
)

const (
	// ReadThreshold is how long a visit must last to count as a read.
	ReadThreshold = 30
	// MaxReadSeconds caps one reader's time on one post per day.
	MaxReadSeconds = 4 * 60 * 60
	// MaxRangeDays bounds a stats query.
	MaxRangeDays = 366
	// DefaultRangeDays is used when no range is given.
	DefaultRangeDays = 30
	dayLayout        = "2006-01-02"
)

// Viewer identifies who saw a post: the user when signed in, else the
// client's session id. Views are counted once per viewer per hour.
func Viewer(userID int64, sessionID string) (string, error) {
	if userID > 0 {
		return "u:" + strconv.FormatInt(userID, 10), nil
	}
	if sessionID == "" || utf8.RuneCountInString(sessionID) > 64 {
		return "", errs.Invalid("analytics.session_required", "session id is required for anonymous readers")
	}
	return "s:" + sessionID, nil
}

// View is one page view.
type View struct {
	PostID   int64
	UserID   int64
	Viewer   string
	Referrer string
	At       time.Time
}

// Read is time spent on a post.
type Read struct {
	PostID  int64
	UserID  int64
	Viewer  string
	Seconds int
	At      time.Time
}

// Clamp keeps seconds in a sane range (clients lie, tabs stay open).
func Clamp(seconds int) int { return min(max(seconds, 0), MaxReadSeconds) }

// Engagement is one counted reaction (negative when undone).
type Engagement struct {
	EventID                string
	PostID                 int64
	At                     time.Time
	Likes, Claps, Comments int64
}

// Day is one post's stats for one UTC day.
type Day struct {
	Day                               time.Time
	Views, Unique, Reads, ReadSeconds int64
	Likes, Claps, Comments            int64
	NewUsers, NewPosts                int64 // site stats only
}

// Add sums o into d.
func (d *Day) Add(o Day) {
	d.Views += o.Views
	d.Unique += o.Unique
	d.Reads += o.Reads
	d.ReadSeconds += o.ReadSeconds
	d.Likes += o.Likes
	d.Claps += o.Claps
	d.Comments += o.Comments
	d.NewUsers += o.NewUsers
	d.NewPosts += o.NewPosts
}

// DayString formats a UTC day.
func DayString(t time.Time) string { return t.UTC().Format(dayLayout) }

// ParseDay parses YYYY-MM-DD as a UTC day.
func ParseDay(s string) (time.Time, error) {
	t, err := time.Parse(dayLayout, s)
	if err != nil {
		return time.Time{}, errs.Invalid("analytics.day_invalid", "day must be YYYY-MM-DD")
	}
	return t, nil
}

// Truncate returns the UTC day containing t.
func Truncate(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

// Range resolves an inclusive [from, to] query, defaulting to the last
// DefaultRangeDays days ending today.
func Range(from, to string, now time.Time) (time.Time, time.Time, error) {
	end := Truncate(now)
	if to != "" {
		var err error
		if end, err = ParseDay(to); err != nil {
			return time.Time{}, time.Time{}, err
		}
	}
	start := end.AddDate(0, 0, -(DefaultRangeDays - 1))
	if from != "" {
		var err error
		if start, err = ParseDay(from); err != nil {
			return time.Time{}, time.Time{}, err
		}
	}
	if start.After(end) {
		return time.Time{}, time.Time{}, errs.Invalid("analytics.range_invalid", "from is after to")
	}
	if end.Sub(start) >= MaxRangeDays*24*time.Hour {
		return time.Time{}, time.Time{}, errs.Invalid("analytics.range_too_long", "range is longer than a year")
	}
	return start, end, nil
}

// PostTotal is one post's totals over a range.
type PostTotal struct {
	PostID int64
	Total  Day
}

type PostViews struct {
	PostID, Views int64
}

// Event is any domain event from any context, kept for analysis. Payload is
// the event body as JSON with personal fields (emails, IPs, secrets) removed.
type Event struct {
	ID       string
	Type     string
	Topic    string
	At       time.Time
	UserID   int64 // the user the event is about or by, 0 if none
	PostID   int64
	Producer string
	Payload  string
}

// Batch is what one pass of the warehouse consumer writes.
type Batch struct {
	Events     []Event
	Views      []View
	Reads      []Read
	Engagement []Engagement
	Product    []ClientEvent
}

func (b Batch) Empty() bool {
	return len(b.Events)+len(b.Views)+len(b.Reads)+len(b.Engagement)+len(b.Product) == 0
}

// Posts is the authorship projection (Postgres, from content.post.v1). It
// decides who may see a post's stats and which views are an author's own.
type Posts interface {
	UpsertPost(ctx context.Context, postID, authorID int64) error
	// Author returns who wrote postID; 0 when unknown.
	Author(ctx context.Context, postID int64) (int64, error)
	// Authors returns the known author of each post in ids.
	Authors(ctx context.Context, ids []int64) (map[int64]int64, error)
	// PostsBy lists the ids of the posts authorID wrote.
	PostsBy(ctx context.Context, authorID int64) ([]int64, error)
	// Forget drops the user's posts from the projection and records the
	// purge acknowledgement.
	Forget(ctx context.Context, userID int64) error
}

// Warehouse is the analytics store (ClickHouse): every event as it
// happened, and the numbers computed from them at query time.
type Warehouse interface {
	// Write stores a batch. Rows carry their own ids, so writing the same
	// batch twice (redelivery) does not double count.
	Write(ctx context.Context, b Batch) error
	PostDays(ctx context.Context, postID int64, from, to time.Time) ([]Day, error)
	PostTotals(ctx context.Context, ids []int64, from, to time.Time) ([]PostTotal, error)
	// Trending ranks posts by views since from.
	Trending(ctx context.Context, from time.Time, limit int) ([]PostViews, error)
	// Views returns all-time views of each post in ids that has any.
	Views(ctx context.Context, ids []int64) (map[int64]int64, error)
	// SiteDays sums every post per day, with sign-ups and publications.
	SiteDays(ctx context.Context, from, to time.Time) ([]Day, error)
	// Product computes the product dashboard for the days from since to
	// today (UTC days).
	Product(ctx context.Context, since, today time.Time) (Product, error)
	// Purge anonymizes the user as a reader, deletes their own events and
	// the stats of posts (their posts).
	Purge(ctx context.Context, userID int64, posts []int64) error
}
