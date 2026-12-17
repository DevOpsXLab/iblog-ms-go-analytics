// Package purgeack is the participant side of identity's account-purge saga:
// decode PurgeRequested, and build the PurgeStepCompleted ack that a service
// writes to its outbox in the same transaction as its deletes.
package purgeack

import (
	"context"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"

	identityv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/identity/v1"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/kafkax"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/msg"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/outbox"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/topics"
)

// Requested returns the user id when rec is a PurgeRequested naming service.
func Requested(rec *kgo.Record, service string) (int64, bool, error) {
	var m identityv1.AccountPurgeEvent
	if err := kafkax.Decode(rec, &m); err != nil {
		return 0, false, err
	}
	r := m.GetRequested()
	if r == nil {
		return 0, false, nil
	}
	for _, p := range r.GetParticipants() {
		if p == service {
			return r.GetUserId(), true, nil
		}
	}
	return 0, false, nil
}

// Ack is the outbox message telling identity this service is done.
func Ack(ctx context.Context, service string, userID int64) outbox.Message {
	key := strconv.FormatInt(userID, 10)
	return outbox.Message{
		Topic: topics.AccountPurge, Key: key, Type: "identity.purge.step_completed", TraceParent: msg.TraceParent(ctx),
		Payload: &identityv1.AccountPurgeEvent{
			Meta: msg.EventMeta(ctx, service, "identity.purge.step_completed", userID, 0),
			Event: &identityv1.AccountPurgeEvent_StepCompleted{StepCompleted: &identityv1.PurgeStepCompleted{
				UserId: userID, Service: service,
			}},
		},
	}
}
