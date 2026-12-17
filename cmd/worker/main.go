// Command worker runs the analytics outbox relay, the authorship/purge
// consumer and the warehouse consumer that writes every event to ClickHouse.
package main

import (
	"context"
	"errors"

	"golang.org/x/sync/errgroup"

	"github.com/iBlog/iblog-ms-go-analytics/internal/app"
	"github.com/iBlog/iblog-ms-go-analytics/internal/app/runx"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/kafkax"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/outbox"
	"github.com/iBlog/iblog-ms-go-analytics/internal/interfaces/consumers"
)

func main() {
	ctx, stop := runx.SignalContext()
	defer stop()
	a, err := app.New(ctx, "analytics-relay")
	if err != nil {
		runx.Fatal("analytics worker", err)
	}
	defer a.Close()

	log := a.Infra.Log
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return (&outbox.Relay{Pool: a.Infra.Pool, Producer: a.Producer, Log: log}).Run(ctx) })
	g.Go(func() error {
		return (&kafkax.Consumer{Brokers: a.Cfg.KafkaBrokers, Group: "analytics", Topics: consumers.Topics,
			Handler: consumers.Handlers{App: a.Svc}.Handle, Log: log}).Run(ctx)
	})
	g.Go(func() error {
		return (&kafkax.BatchConsumer{Brokers: a.Cfg.KafkaBrokers, Group: "analytics-warehouse", Topics: consumers.WarehouseTopics,
			Handler: consumers.Warehouse{App: a.Svc, Log: log}.Handle, Log: log}).Run(ctx)
	})
	if err := g.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		runx.Fatal("analytics worker", err)
	}
}
