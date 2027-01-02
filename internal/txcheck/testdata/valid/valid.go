package valid

import (
	"context"
	"github.com/jackc/pgx/v5"
	db "github.com/sumup/crdbpgx"
)

type store struct{ pool *db.Pool }

func (s *store) update(ctx context.Context, other *store) error {
	return s.pool.InTxFunc(ctx, pgx.TxOptions{}, func(tx db.Tx) error {
		if _, err := tx.Exec(ctx, "UPDATE users SET active = true"); err != nil {
			return err
		}
		_, err := other.pool.Exec(ctx, "SELECT 1")
		return err
	})
}
func shadow(ctx context.Context, pool *db.Pool) error {
	return pool.InTxFunc(ctx, pgx.TxOptions{}, func(pool db.Tx) error {
		_, err := pool.Exec(ctx, "SELECT 1")
		return err
	})
}

func batch(ctx context.Context, p *db.Pool) error {
	return p.SendBatchFunc(ctx, func() *pgx.Batch { b := new(pgx.Batch); return b })
}

type unrelated struct{}

func (unrelated) InTx(fn func()) { fn() }
func (unrelated) Exec()          {}
func otherAPI(u unrelated)       { u.InTx(func() { u.Exec() }) }

func reset(ctx context.Context, p *db.Pool) error {
	var b *pgx.Batch
	return p.SendBatchFunc(ctx, func() *pgx.Batch { b = new(pgx.Batch); return b })
}
