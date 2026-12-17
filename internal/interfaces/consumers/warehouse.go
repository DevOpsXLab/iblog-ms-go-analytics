package consumers

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	analyticsv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/analytics/v1"
	commonv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/common/v1"
	contentv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/content/v1"
	engagementv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/engagement/v1"
	identityv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/identity/v1"
	mediav1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/media/v1"
	moderationv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/moderation/v1"
	publicationv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/publication/v1"
	socialv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/social/v1"
	"github.com/iBlog/iblog-ms-go-analytics/internal/application"
	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/stats"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/kafkax"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/topics"
)

// eventTopics maps every event topic to its envelope message. All of them
// go to the warehouse.
var eventTopics = map[string]func() proto.Message{
	topics.IdentityUser: func() proto.Message { return &identityv1.UserEvent{} },
	topics.AccountPurge: func() proto.Message { return &identityv1.AccountPurgeEvent{} },
	topics.ContentPost:  func() proto.Message { return &contentv1.PostEvent{} },
	topics.Publication:  func() proto.Message { return &publicationv1.PublicationEvent{} },
	topics.Engagement:   func() proto.Message { return &engagementv1.EngagementEvent{} },
	topics.Social:       func() proto.Message { return &socialv1.SocialEvent{} },
	topics.Moderation:   func() proto.Message { return &moderationv1.ModerationEvent{} },
	topics.Track:        func() proto.Message { return &analyticsv1.TrackEvent{} },
	topics.MediaAsset:   func() proto.Message { return &mediav1.AssetEvent{} },
}

// WarehouseTopics are consumed by Warehouse (group "analytics-warehouse").
var WarehouseTopics = func() []string {
	out := make([]string, 0, len(eventTopics))
	for t := range eventTopics {
		out = append(out, t)
	}
	return out
}()

type Warehouse struct {
	App *application.Service
	Log *slog.Logger
}

// Handle turns one poll's records into a batch. A record that cannot be
// decoded is logged and skipped: retrying would never fix it.
func (w Warehouse) Handle(ctx context.Context, recs []*kgo.Record) error {
	var b stats.Batch
	for _, rec := range recs {
		newMsg, ok := eventTopics[rec.Topic]
		if !ok {
			continue
		}
		m := newMsg()
		if err := kafkax.Decode(rec, m); err != nil {
			w.Log.WarnContext(ctx, "warehouse: skipping undecodable event", "topic", rec.Topic, "offset", rec.Offset, "err", err)
			continue
		}
		add(&b, rec, m)
	}
	return w.App.Ingest(ctx, b)
}

func add(b *stats.Batch, rec *kgo.Record, m proto.Message) {
	meta := metaOf(m)
	at := meta.GetOccurredAt().AsTime()
	if meta.GetOccurredAt() == nil {
		at = rec.Timestamp
	}
	switch e := m.(type) {
	case *analyticsv1.TrackEvent:
		// Tracking signals have their own tables; client events are kept
		// with the rest.
		if v := e.GetPostViewed(); v != nil {
			if viewer, err := stats.Viewer(v.GetUserId(), v.GetSessionId()); err == nil {
				b.Views = append(b.Views, stats.View{PostID: v.GetPostId(), UserID: v.GetUserId(), Viewer: viewer, Referrer: v.GetReferrer(), At: at})
			}
			return
		}
		if c := e.GetClientEvent(); c != nil {
			p := c.GetProps()
			post, _ := strconv.ParseInt(p["post_id"], 10, 64)
			value, _ := strconv.Atoi(p["value"])
			if ev, err := stats.NewClientEvent(stats.ClientEvent{ID: meta.GetEventId(), Name: c.GetName(), Visitor: c.GetSessionId(), UserID: c.GetUserId(),
				Path: p["path"], PostID: post, Value: value, Lang: p["lang"], Referrer: p["referrer"], At: at}); err == nil {
				b.Product = append(b.Product, ev)
			}
			return
		}
		if r := e.GetPostRead(); r != nil {
			if viewer, err := stats.Viewer(r.GetUserId(), r.GetSessionId()); err == nil {
				b.Reads = append(b.Reads, stats.Read{PostID: r.GetPostId(), UserID: r.GetUserId(), Viewer: viewer, Seconds: int(r.GetSeconds()), At: at})
			}
			return
		}
	case *engagementv1.EngagementEvent:
		if g, ok := engagement(e); ok {
			g.EventID, g.At = meta.GetEventId(), at
			b.Engagement = append(b.Engagement, g)
		}
	}
	body, userID, postID := payload(m)
	typ := meta.GetEventType()
	if typ == "" {
		typ = header(rec, "event_type")
	}
	id := meta.GetEventId()
	if id == "" {
		id = rec.Topic + "/" + strconv.Itoa(int(rec.Partition)) + "/" + strconv.FormatInt(rec.Offset, 10)
	}
	b.Events = append(b.Events, stats.Event{ID: id, Type: typ, Topic: rec.Topic, At: at,
		UserID: userID, PostID: postID, Producer: meta.GetProducer(), Payload: body})
}

func engagement(m *engagementv1.EngagementEvent) (stats.Engagement, bool) {
	var e stats.Engagement
	switch {
	case m.GetLiked() != nil:
		e.PostID, e.Likes = m.GetLiked().GetPostId(), 1
	case m.GetUnliked() != nil:
		e.PostID, e.Likes = m.GetUnliked().GetPostId(), -1
	case m.GetClapped() != nil:
		e.PostID, e.Claps = m.GetClapped().GetPostId(), int64(m.GetClapped().GetCount())
	case m.GetCommentAdded() != nil:
		e.PostID, e.Comments = m.GetCommentAdded().GetPostId(), 1
	case m.GetCommentDeleted() != nil:
		e.PostID, e.Comments = m.GetCommentDeleted().GetPostId(), -1
	default:
		return e, false
	}
	return e, e.PostID != 0
}

// metaOf reads the "meta" field every envelope starts with.
func metaOf(m proto.Message) *commonv1.EventMeta {
	r := m.ProtoReflect()
	f := r.Descriptor().Fields().ByName("meta")
	if f == nil || f.Kind() != protoreflect.MessageKind || !r.Has(f) {
		return nil
	}
	meta, _ := r.Get(f).Message().Interface().(*commonv1.EventMeta)
	return meta
}

// private names fields never stored: contact details, network addresses,
// secrets. Matched on the snake_case field name.
var private = []string{"email", "ip", "password", "token", "secret", "code", "user_agent", "phone"}

func isPrivate(name string) bool {
	for _, p := range private {
		if name == p || strings.HasSuffix(name, "_"+p) || strings.HasPrefix(name, p+"_") {
			return true
		}
	}
	return false
}

// payload returns the event body (the oneof member, without meta) as JSON
// with private fields removed, plus the user and post it is about.
func payload(m proto.Message) (string, int64, int64) {
	raw, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(m)
	if err != nil {
		return "{}", 0, 0
	}
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil {
		return "{}", 0, 0
	}
	delete(doc, "meta")
	scrub(doc)
	var userID, postID int64
	for _, body := range doc {
		if obj, ok := body.(map[string]any); ok {
			userID = firstID(obj, "user_id", "actor_id", "author_id", "reporter_id", "follower_id", "owner_id")
			postID = firstID(obj, "post_id")
		}
	}
	out, _ := json.Marshal(doc)
	return string(out), userID, postID
}

func scrub(v any) {
	switch t := v.(type) {
	case map[string]any:
		for k, x := range t {
			if isPrivate(k) {
				delete(t, k)
				continue
			}
			scrub(x)
		}
	case []any:
		for _, x := range t {
			scrub(x)
		}
	}
}

// firstID returns the first present id; protojson writes int64 as a string.
func firstID(obj map[string]any, keys ...string) int64 {
	for _, k := range keys {
		switch v := obj[k].(type) {
		case string:
			if n, err := strconv.ParseInt(v, 10, 64); err == nil && n != 0 {
				return n
			}
		case float64:
			if v != 0 {
				return int64(v)
			}
		}
	}
	return 0
}

func header(rec *kgo.Record, key string) string {
	for _, h := range rec.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}
