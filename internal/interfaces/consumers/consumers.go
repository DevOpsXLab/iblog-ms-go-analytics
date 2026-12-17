// Package consumers feeds Kafka messages to the analytics context: the
// authorship projection and purges one by one, and every event in batches
// to the warehouse.
package consumers

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	contentv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/content/v1"
	"github.com/iBlog/iblog-ms-go-analytics/internal/application"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/kafkax"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/purgeack"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/topics"
)

// Topics are consumed by Handlers (group "analytics").
var Topics = []string{topics.ContentPost, topics.AccountPurge}

type Handlers struct{ App *application.Service }

// Handle is idempotent: authorship is an upsert, a purge can run twice.
func (h Handlers) Handle(ctx context.Context, rec *kgo.Record) error {
	switch kafkax.BaseTopic(rec.Topic) {
	case topics.ContentPost:
		var m contentv1.PostEvent
		if err := kafkax.Decode(rec, &m); err != nil {
			return err
		}
		if e := m.GetCreated(); e != nil {
			return h.App.PostWritten(ctx, e.GetPostId(), e.GetAuthorId())
		}
		if e := m.GetPublished(); e != nil {
			return h.App.PostWritten(ctx, e.GetPostId(), e.GetAuthorId())
		}
	case topics.AccountPurge:
		userID, ok, err := purgeack.Requested(rec, "analytics")
		if err != nil || !ok {
			return err
		}
		return h.App.PurgeUser(ctx, userID)
	default:
		return kafkax.Permanent(fmt.Errorf("analytics: unexpected topic %s", rec.Topic))
	}
	return nil
}
