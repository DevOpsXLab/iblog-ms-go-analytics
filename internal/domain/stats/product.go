package stats

import (
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/shared/errs"
)

// Product analytics events. Clients may send only ClientEvents; sign-ups and
// publications come from identity and content events, so the funnel cannot
// be faked from a browser.
const (
	EventPageView   = "page_view"
	EventReadTime   = "read_time"   // value: seconds actively on a post
	EventSignupOpen = "signup_open" // the signup form was shown
	// MaxClientReadSeconds caps one read_time event (a tab left open).
	MaxClientReadSeconds = 60 * 60
)

var (
	clientEvents = map[string]bool{EventPageView: true, EventReadTime: true, EventSignupOpen: true}
	visitorRe    = regexp.MustCompile(`^[A-Za-z0-9-]{8,64}$`)
)

// ClientEvent is one product event from a browser.
type ClientEvent struct {
	ID       string // event id: duplicates are merged
	Name     string
	Visitor  string
	UserID   int64
	Path     string
	PostID   int64
	Value    int
	Lang     string
	Referrer string // host only
	At       time.Time
}

// NewClientEvent validates and normalizes e: known name, a visitor id (or a
// signed-in user), a path from "/", and only the referrer's host (full URLs
// can carry tokens).
func NewClientEvent(e ClientEvent) (ClientEvent, error) {
	if !clientEvents[e.Name] {
		return e, errs.Invalid("analytics.event_unknown", "unknown event %q", e.Name)
	}
	if e.UserID == 0 && !visitorRe.MatchString(e.Visitor) {
		return e, errs.Invalid("analytics.visitor_invalid", "visitor: 8-64 letters, digits or dashes")
	}
	if e.UserID != 0 && e.Visitor == "" {
		e.Visitor = "u" + itoa(e.UserID)
	}
	e.Path = clipRunes(e.Path, 300)
	if e.Path != "" && !strings.HasPrefix(e.Path, "/") {
		return e, errs.Invalid("analytics.path_invalid", "path must start with /")
	}
	e.Lang = clipRunes(e.Lang, 8)
	e.Referrer = clipRunes(refHost(e.Referrer), 120)
	if e.Name == EventReadTime {
		if e.PostID <= 0 || e.Value <= 0 {
			return e, errs.Invalid("analytics.read_invalid", "read_time needs post_id and value > 0")
		}
		e.Value = min(e.Value, MaxClientReadSeconds)
	} else {
		e.Value = max(e.Value, 0)
	}
	return e, nil
}

func refHost(ref string) string {
	ref = strings.TrimSpace(ref)
	if _, rest, ok := strings.Cut(ref, "://"); ok {
		ref = rest
	}
	host, _, _ := strings.Cut(ref, "/")
	host, _, _ = strings.Cut(host, "?")
	return strings.ToLower(host)
}

func clipRunes(s string, n int) string {
	s = strings.TrimSpace(s)
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// Product is the product dashboard.
type Product struct {
	Days                      int
	DAU, Signups              []DayCount
	WAU, MAU                  int64
	AvgReadSeconds, ReadHours float64
	Funnel                    []KeyCount // visit, signup_open, signup, first_publish
	Cohort                    int64
	D1, D7, D30               float64
	TopPaths, Languages       []KeyCount
}

type DayCount struct {
	Day   time.Time
	Count int64
}

type KeyCount struct {
	Key   string
	Count int64
}
