// Package postgres keeps the authorship projection (who wrote which post)
// and the outbox for purge acknowledgements. The stats live in ClickHouse.
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/iBlog/iblog-ms-go-analytics/internal/domain/stats"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/outbox"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/pgxx"
	"github.com/iBlog/iblog-ms-go-analytics/internal/infrastructure/purgeack"
)

const service = "analytics"

type Store struct{ Pool *pgxpool.Pool }

var _ stats.Posts = (*Store)(nil)

func (s *Store) UpsertPost(ctx context.Context, postID, authorID int64) error {
	_, err := s.Pool.Exec(ctx, `INSERT INTO post_refs (id, author_id) VALUES ($1,$2)
		ON CONFLICT (id) DO UPDATE SET author_id = EXCLUDED.author_id`, postID, authorID)
	return err
}

func (s *Store) Author(ctx context.Context, postID int64) (int64, error) {
	var a int64
	err := s.Pool.QueryRow(ctx, `SELECT author_id FROM post_refs WHERE id=$1`, postID).Scan(&a)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return a, err
}

func (s *Store) Authors(ctx context.Context, ids []int64) (map[int64]int64, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id, author_id FROM post_refs WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int64]int64, len(ids))
	for rows.Next() {
		var id, a int64
		if err := rows.Scan(&id, &a); err != nil {
			return nil, err
		}
		out[id] = a
	}
	return out, rows.Err()
}

func (s *Store) PostsBy(ctx context.Context, authorID int64) ([]int64, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id FROM post_refs WHERE author_id=$1 ORDER BY id`, authorID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

func (s *Store) Forget(ctx context.Context, userID int64) error {
	return pgxx.WithTx(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM post_refs WHERE author_id = $1`, userID); err != nil {
			return err
		}
		return outbox.Add(ctx, tx, purgeack.Ack(ctx, service, userID))
	})
}
