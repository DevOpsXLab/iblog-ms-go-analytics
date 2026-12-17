package stats

import (
	"testing"

	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/shared/errs"
)

func TestNewClientEvent(t *testing.T) {
	for _, c := range []struct {
		in   ClientEvent
		code string
	}{
		{ClientEvent{Name: "signup", Visitor: "abcdefgh"}, "analytics.event_unknown"}, // server-side only
		{ClientEvent{Name: "page_view", Visitor: "short"}, "analytics.visitor_invalid"},
		{ClientEvent{Name: "page_view", Visitor: "abcdefgh", Path: "http://x"}, "analytics.path_invalid"},
		{ClientEvent{Name: "read_time", Visitor: "abcdefgh"}, "analytics.read_invalid"},
	} {
		if _, err := NewClientEvent(c.in); !errs.Is(err, c.code) {
			t.Errorf("%+v: %v, want %s", c.in, err, c.code)
		}
	}
	e, err := NewClientEvent(ClientEvent{Name: "read_time", UserID: 7, PostID: 1, Value: 99999, Referrer: "https://Example.com/a?token=x"})
	if err != nil || e.Visitor != "u7" || e.Value != MaxClientReadSeconds || e.Referrer != "example.com" {
		t.Fatalf("normalized = %+v %v", e, err)
	}
}
