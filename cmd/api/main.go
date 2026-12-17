// Command api serves AnalyticsService over gRPC plus health over HTTP.
package main

import (
	analyticsv1 "github.com/iBlog/iblog-ms-go-analytics/gen/iblog/analytics/v1"
	"github.com/iBlog/iblog-ms-go-analytics/internal/app"
	"github.com/iBlog/iblog-ms-go-analytics/internal/app/runx"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/accessrules"
	"github.com/iBlog/iblog-ms-go-analytics/internal/interfaces/grpcapi"
	"github.com/iBlog/iblog-ms-go-analytics/internal/interfaces/grpcx"
)

func main() {
	ctx, stop := runx.SignalContext()
	defer stop()
	a, err := app.New(ctx, "analytics-api")
	if err != nil {
		runx.Fatal("analytics api", err)
	}
	defer a.Close()
	if err := a.Infra.RequireVerifier(); err != nil {
		runx.Fatal("analytics api", err)
	}
	rules := &accessrules.Store{Redis: a.Infra.Redis, Log: a.Infra.Log}
	go rules.Run(ctx)
	gs := grpcx.NewServer(grpcx.ServerOptions{Policies: rules.Policies, Verifier: a.Infra.Verifier, Log: a.Infra.Log})
	analyticsv1.RegisterAnalyticsServiceServer(gs, &grpcapi.Server{App: a.Svc})
	if err := runx.Serve(ctx, a.Infra.Log, a.Cfg.GRPCAddr, gs, a.Cfg.HTTPAddr, runx.Health(a.Infra.Pool, nil, a.ClickHouse.Ping)); err != nil {
		runx.Fatal("analytics api", err)
	}
}
