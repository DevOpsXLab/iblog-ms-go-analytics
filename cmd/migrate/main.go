// Command migrate applies the analytics service's migrations: Postgres
// (DB_DSN, goose; any goose command) and, on "up", ClickHouse (CLICKHOUSE_URL).
package main

import (
	"context"
	"errors"
	"os"

	"github.com/iBlog/iblog-ms-go-analytics/internal/app/runx"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/clickhouse"
	"github.com/iBlog/iblog-ms-go-analytics/migrations"
	chmigrations "github.com/iBlog/iblog-ms-go-analytics/migrations/clickhouse"
)

func main() {
	if err := runx.Migrate(migrations.FS, os.Args[1:]); err != nil {
		runx.Fatal("analytics migrate", err)
	}
	if len(os.Args) > 1 && os.Args[1] != "up" {
		return
	}
	url := os.Getenv("CLICKHOUSE_URL")
	if url == "" {
		runx.Fatal("analytics migrate", errors.New("CLICKHOUSE_URL is required"))
	}
	if err := clickhouse.Migrate(context.Background(), url, chmigrations.FS); err != nil {
		runx.Fatal("analytics migrate clickhouse", err)
	}
}
