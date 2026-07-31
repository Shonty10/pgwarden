package failover

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PgPromoter promotes a replica via Postgres's built-in pg_promote()
// function (available since PG12) and checks recovery status through the
// same pool, both of which satisfy Promoter.
type PgPromoter struct {
	pool *pgxpool.Pool
}

func NewPgPromoter(ctx context.Context, dsn string) (*PgPromoter, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return &PgPromoter{pool: pool}, nil
}

func (p *PgPromoter) Promote(ctx context.Context) error {
	_, err := p.pool.Exec(ctx, "SELECT pg_promote()")
	return err
}

func (p *PgPromoter) IsPrimary(ctx context.Context) (bool, error) {
	var inRecovery bool
	if err := p.pool.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil {
		return false, err
	}
	return !inRecovery, nil
}

func (p *PgPromoter) Close() {
	p.pool.Close()
}
