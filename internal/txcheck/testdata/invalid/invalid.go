package invalid

import (
	"context"
	"github.com/jackc/pgx/v5"
	db "github.com/sumup/crdbpgx"
)

type store struct{ pool *db.Pool }

func (s *store) update(ctx context.Context) error {
	return s.pool.InTxFunc(ctx, pgx.TxOptions{}, func(tx db.Tx) error {
		defer tx.Rollback(ctx)
		if _, err := s.pool.Exec(ctx, "UPDATE users SET active = true"); err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
}

func query(ctx context.Context, r db.Runner) error {
	return r.InTx(ctx, pgx.TxOptions{}, func(tx db.Runner) error {
		_, err := r.QueryRow[int](ctx, pgx.RowTo[int], "SELECT 1")
		return err
	})
}
func batch(ctx context.Context, p *db.Pool) error {
	b := new(pgx.Batch)
	return p.SendBatchFunc(ctx, func() *pgx.Batch { return b })
}

func methodExpression(ctx context.Context, p *db.Pool) error {
	return (*db.Pool).InTx(p, ctx, pgx.TxOptions{}, func(tx db.Runner) error {
		_, err := p.Exec(ctx, "SELECT 1")
		return err
	})
}
