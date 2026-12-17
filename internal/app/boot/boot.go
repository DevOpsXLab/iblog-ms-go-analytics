// Package boot opens the infrastructure every service shares: its Postgres
// pool, its Redis cache and the JWKS verifier for caller tokens.
package boot

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/iBlog/iblog-ms-go-analytics/internal/app/config"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/jwtx"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/pgxx"
)

type Infra struct {
	Log      *slog.Logger
	Pool     *pgxpool.Pool
	Redis    redis.UniversalClient
	Verifier *jwtx.Verifier
}

func Open(ctx context.Context, b config.Base) (*Infra, error) {
	log := b.Logger()
	pool, err := pgxx.Open(ctx, b.DBDSN)
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	opt, err := redis.ParseURL(b.RedisURL)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("REDIS_URL: %w", err)
	}
	rdb := redis.NewClient(opt)
	in := &Infra{Log: log, Pool: pool, Redis: rdb}
	if b.JWKSURL != "" {
		in.Verifier = jwtx.NewJWKSVerifier(b.JWKSURL)
	}
	return in, nil
}

// RequireVerifier fails for services whose API needs caller identity.
func (in *Infra) RequireVerifier() error {
	if in.Verifier == nil {
		return errors.New("JWKS_URL is required")
	}
	return nil
}

func (in *Infra) Close() {
	_ = in.Redis.Close()
	in.Pool.Close()
}
