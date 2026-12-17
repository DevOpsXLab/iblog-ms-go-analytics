// Package kafkatrack publishes tracking signals straight to Kafka. There is
// no database write to stay consistent with, so no outbox: a lost signal is
// acceptable, a slow page is not.
package kafkatrack

import (
	"context"
	"log/slog"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	analyticsv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/analytics/v1"
	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/stats"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/msg"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/topics"
)

type Tracker struct {
	Client *kgo.Client
	Log    *slog.Logger
}

func session(viewer string) string {
	s, _ := strings.CutPrefix(viewer, "s:")
	if strings.HasPrefix(viewer, "u:") {
		return ""
	}
	return s
}

func (t Tracker) send(ctx context.Context, postID int64, key, typ string, ev *analyticsv1.TrackEvent) {
	ev.Meta = msg.EventMeta(ctx, "analytics", typ, postID, 0)
	b, err := proto.Marshal(ev)
	if err != nil {
		t.Log.WarnContext(ctx, "track marshal", "err", err)
		return
	}
	rec := &kgo.Record{Topic: topics.Track, Key: []byte(key), Value: b,
		Headers: []kgo.RecordHeader{{Key: "event_type", Value: []byte(typ)}}}
	// Detached from the request: the page must not wait, and a cancelled
	// request must not drop the signal.
	t.Client.Produce(context.WithoutCancel(ctx), rec, func(_ *kgo.Record, err error) {
		if err != nil {
			t.Log.Warn("track produce", "err", err)
		}
	})
}

func (t Tracker) View(ctx context.Context, v stats.View) {
	t.send(ctx, v.PostID, strconv.FormatInt(v.PostID, 10), "analytics.post.viewed", &analyticsv1.TrackEvent{Event: &analyticsv1.TrackEvent_PostViewed{
		PostViewed: &analyticsv1.PostViewed{PostId: v.PostID, UserId: v.UserID, SessionId: session(v.Viewer), Referrer: v.Referrer}}})
}

func (t Tracker) Read(ctx context.Context, r stats.Read) {
	t.send(ctx, r.PostID, strconv.FormatInt(r.PostID, 10), "analytics.post.read", &analyticsv1.TrackEvent{Event: &analyticsv1.TrackEvent_PostRead{
		PostRead: &analyticsv1.PostRead{PostId: r.PostID, UserId: r.UserID, Seconds: int32(r.Seconds), SessionId: session(r.Viewer)}}})
}

func (t Tracker) ClientEvent(ctx context.Context, e stats.ClientEvent) {
	// Keyed by visitor: one visitor's events stay in order.
	t.send(ctx, e.PostID, e.Visitor, "analytics.client."+e.Name, &analyticsv1.TrackEvent{Event: &analyticsv1.TrackEvent_ClientEvent{
		ClientEvent: &analyticsv1.ClientEvent{Name: e.Name, SessionId: e.Visitor, UserId: e.UserID, Props: map[string]string{
			"path": e.Path, "post_id": strconv.FormatInt(e.PostID, 10), "value": strconv.Itoa(e.Value),
			"lang": e.Lang, "referrer": e.Referrer,
		}}}})
}
