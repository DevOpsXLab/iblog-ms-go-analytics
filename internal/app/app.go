// Package app wires the analytics service.
package app

import (
	"context"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/iBlog/iblog-ms-go-analytics/internal/app/boot"
	"github.com/iBlog/iblog-ms-go-analytics/internal/app/config"
	"github.com/iBlog/iblog-ms-go-analytics/internal/application"
	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/shared/ddd"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/clickhouse"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/kafkatrack"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/kafkax"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/postgres"
)

type App struct {
	Cfg        config.Analytics
	Infra      *boot.Infra
	ClickHouse driver.Conn
	Svc        *application.Service
	Producer   *kgo.Client
}

// New wires the service; clientID names the Kafka producer (api or relay).
func New(ctx context.Context, clientID string) (*App, error) {
	cfg, err := config.Load[config.Analytics]()
	if err != nil {
		return nil, err
	}
	in, err := boot.Open(ctx, cfg.Base)
	if err != nil {
		return nil, err
	}
	ch, err := clickhouse.Open(ctx, cfg.ClickHouseURL)
	if err != nil {
		in.Close()
		return nil, err
	}
	producer, err := kafkax.NewProducer(cfg.KafkaBrokers, clientID)
	if err != nil {
		_ = ch.Close()
		in.Close()
		return nil, err
	}
	svc := &application.Service{
		Posts:     &postgres.Store{Pool: in.Pool},
		Warehouse: &clickhouse.Store{Conn: ch},
		Tracker:   kafkatrack.Tracker{Client: producer, Log: in.Log},
		Clock:     ddd.SystemClock{},
	}
	return &App{Cfg: cfg, Infra: in, ClickHouse: ch, Svc: svc, Producer: producer}, nil
}

func (a *App) Close() {
	a.Producer.Close() // flushes buffered tracking records
	_ = a.ClickHouse.Close()
	a.Infra.Close()
}
