package health

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PgPinger pings a Postgres server through a connection pool. It satisfies
// Pinger, so pgxpool.Pool needs no wrapping — this exists only to document
// the production implementation and to construct the pool.
type PgPinger struct {
	pool *pgxpool.Pool
}

func NewPgPinger(ctx context.Context, dsn string) (*PgPinger, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return &PgPinger{pool: pool}, nil
}

func (p *PgPinger) Ping(ctx context.Context) error {
	return p.pool.Ping(ctx)
}

func (p *PgPinger) Close() {
	p.pool.Close()
}
