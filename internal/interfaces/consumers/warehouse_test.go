package consumers

import (
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/timestamppb"

	analyticsv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/analytics/v1"
	commonv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/common/v1"
	engagementv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/engagement/v1"
	identityv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/identity/v1"
	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/stats"
)

func TestAdd(t *testing.T) {
	at := time.Date(2026, 10, 6, 12, 0, 0, 0, time.UTC)
	meta := func(id, typ string) *commonv1.EventMeta {
		return &commonv1.EventMeta{EventId: id, EventType: typ, OccurredAt: timestamppb.New(at), Producer: "x"}
	}
	var b stats.Batch
	add(&b, &kgo.Record{Topic: "identity.user.v1"}, &identityv1.UserEvent{Meta: meta("e1", "identity.user.registered"),
		Event: &identityv1.UserEvent_Registered{Registered: &identityv1.UserRegistered{UserId: 5, Username: "ann", Email: "a@x.dev"}}})
	add(&b, &kgo.Record{Topic: "engagement.v1"}, &engagementv1.EngagementEvent{Meta: meta("e2", "engagement.post.liked"),
		Event: &engagementv1.EngagementEvent_Liked{Liked: &engagementv1.PostLiked{PostId: 7, UserId: 5}}})
	add(&b, &kgo.Record{Topic: "analytics.track.v1"}, &analyticsv1.TrackEvent{Meta: meta("e3", "analytics.post.viewed"),
		Event: &analyticsv1.TrackEvent_PostViewed{PostViewed: &analyticsv1.PostViewed{PostId: 7, SessionId: "s1"}}})

	if len(b.Events) != 2 || len(b.Engagement) != 1 || len(b.Views) != 1 {
		t.Fatalf("batch = %+v", b)
	}
	e := b.Events[0]
	if e.ID != "e1" || e.Type != "identity.user.registered" || e.UserID != 5 || !e.At.Equal(at) {
		t.Fatalf("event = %+v", e)
	}
	if strings.Contains(e.Payload, "a@x.dev") || !strings.Contains(e.Payload, "ann") {
		t.Fatalf("payload not scrubbed: %s", e.Payload)
	}
	if g := b.Engagement[0]; g.EventID != "e2" || g.PostID != 7 || g.Likes != 1 {
		t.Fatalf("engagement = %+v", g)
	}
	if b.Events[1].PostID != 7 || b.Views[0].Viewer != "s:s1" {
		t.Fatalf("got %+v %+v", b.Events[1], b.Views[0])
	}
}
