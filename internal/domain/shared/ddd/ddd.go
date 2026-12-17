// Package ddd holds the building blocks every bounded context shares:
// the domain event contract and the clock.
// Nothing here knows about proto, Kafka or Postgres.
package ddd

import "time"

// Event is a fact the domain recorded. Infrastructure maps it to proto.
type Event interface {
	// EventName is "<context>.<entity>.<verb>", e.g. "identity.user.registered".
	EventName() string
}

// Clock is injected so domain logic stays testable.
type Clock interface{ Now() time.Time }

// SystemClock is the real clock, in UTC.
type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now().UTC() }
