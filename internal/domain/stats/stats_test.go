package stats

import (
	"testing"
	"time"

	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/shared/errs"
)

func TestViewerAndRange(t *testing.T) {
	if v, _ := Viewer(5, "abc"); v != "u:5" {
		t.Fatalf("viewer = %q", v)
	}
	if _, err := Viewer(0, ""); !errs.Is(err, "analytics.session_required") {
		t.Fatalf("anon without session: %v", err)
	}
	now := time.Date(2026, 10, 6, 15, 0, 0, 0, time.UTC)
	from, to, err := Range("", "", now)
	if err != nil || DayString(to) != "2026-10-06" || DayString(from) != "2026-09-07" {
		t.Fatalf("default range %v..%v %v", from, to, err)
	}
	if _, _, err := Range("2026-10-07", "2026-10-06", now); !errs.Is(err, "analytics.range_invalid") {
		t.Fatalf("reversed: %v", err)
	}
	if _, _, err := Range("2024-01-01", "2026-01-01", now); !errs.Is(err, "analytics.range_too_long") {
		t.Fatalf("too long: %v", err)
	}
	if Clamp(-3) != 0 || Clamp(1e9) != MaxReadSeconds {
		t.Fatal("clamp")
	}
}
