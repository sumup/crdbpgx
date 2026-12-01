//go:build integration

package crdbpgx

import (
	"context"
	"crypto/rand"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newIntegrationPool(t testing.TB, maxConns int32, opts ...Option) *Pool {
	t.Helper()

	url := os.Getenv("CRDB_TEST_DATABASE_URL")
	require.NotEmpty(t, url, "set CRDB_TEST_DATABASE_URL to a disposable CockroachDB database")
	cfg, err := pgxpool.ParseConfig(url)
	// Do not print connection errors or configuration: the URL may contain credentials.
	require.True(t, err == nil, "parse integration database configuration")
	cfg.MaxConns = maxConns
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	cfg.ConnConfig.ConnectTimeout = 5 * time.Second
	opts = append([]Option{WithContextPropagationBehaviour(ContextPropagationPassthrough)}, opts...)
	pool, err := NewPool(t.Context(), cfg, opts...)
	require.True(t, err == nil, "create integration pool")
	t.Cleanup(pool.Close)
	return pool
}

func TestIntegrationPool_InTx(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name           string
		disableRetries bool
		alwaysRetry    bool
		wantAttempts   int
		wantRows       int
	}{
		{name: "retries the entire transaction", wantAttempts: 2, wantRows: 1},
		{name: "stops at the retry limit", alwaysRetry: true, wantAttempts: 3},
		{name: "honors disabled retries", disableRetries: true, wantAttempts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			pool := newIntegrationPool(t, 1, WithMaxRetries(2))
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			table := pgx.Identifier{"crdbpgx_" + strings.ToLower(rand.Text())}.Sanitize()
			require.NoError(t, pool.ExecFunc(ctx, func(_ context.Context, _ pgconn.CommandTag, err error) error {
				return err
			}, "CREATE TABLE "+table+" (value INT)"))
			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				assert.NoError(t, pool.ExecFunc(cleanupCtx, func(_ context.Context, _ pgconn.CommandTag, err error) error {
					return err
				}, "DROP TABLE "+table))
			})

			if tc.disableRetries {
				ctx = WithDisableRetries(ctx)
			}
			var attempts int
			err := pool.InTx(ctx, pgx.TxOptions{}, func(db Runner) error {
				attempts++

				// Set session variable to enable/disable failures
				shouldFail := attempts == 1 || tc.alwaysRetry
				require.NoError(t, db.ExecFunc(
					ctx,
					func(_ context.Context, _ pgconn.CommandTag, err error) error { return err },
					"SET inject_retry_errors_enabled = "+strconv.FormatBool(shouldFail),
				))

				if err := db.ExecFunc(ctx, func(_ context.Context, _ pgconn.CommandTag, err error) error {
					return err
				}, "INSERT INTO "+table+" VALUES (1)"); err != nil {
					return err
				}

				return nil
			})
			if tc.wantRows == 1 {
				require.NoError(t, err)
			} else {
				var maxRetry *MaxRetryError
				require.ErrorAs(t, err, &maxRetry)
				var pgErr *pgconn.PgError
				require.ErrorAs(t, err, &pgErr)
				assert.Equal(t, CrdbRetryErrCode, pgErr.Code)
			}
			assert.Equal(t, tc.wantAttempts, attempts)

			var rows int
			require.NoError(t, pool.QueryRowFunc(ctx, func(_ context.Context, row pgx.Row) error {
				return row.Scan(&rows)
			}, "SELECT count(*) FROM "+table))
			assert.Equal(t, tc.wantRows, rows, "failed attempts must roll back their writes")
		})
	}
}

func TestIntegrationPool_SendBatchFunc(t *testing.T) {
	t.Parallel()

	newTable := func(t *testing.T, pool *Pool) string {
		t.Helper()

		table := pgx.Identifier{"crdbpgx_" + strings.ToLower(rand.Text())}.Sanitize()
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		require.NoError(t, pool.ExecFunc(ctx, func(_ context.Context, _ pgconn.CommandTag, err error) error {
			return err
		}, "CREATE TABLE "+table+" (value INT)"))
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			assert.NoError(t, pool.ExecFunc(cleanupCtx, func(_ context.Context, _ pgconn.CommandTag, err error) error {
				return err
			}, "DROP TABLE "+table))
		})
		return table
	}

	countRows := func(t *testing.T, pool *Pool, table string) int {
		t.Helper()

		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		rows, err := pool.QueryRow(ctx, pgx.RowTo[int], "SELECT count(*) FROM "+table)
		require.NoError(t, err)
		return rows
	}

	t.Run("runs the result callbacks", func(t *testing.T) {
		t.Parallel()

		pool := newIntegrationPool(t, 1)
		table := newTable(t, pool)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		var (
			inserted int64
			values   []int
		)
		require.NoError(t, pool.SendBatchFunc(ctx, func() *pgx.Batch {
			batch := &pgx.Batch{}
			batch.Queue("INSERT INTO "+table+" VALUES ($1), ($2)", 1, 2).Exec(func(tag pgconn.CommandTag) error {
				inserted = tag.RowsAffected()
				return nil
			})
			batch.Queue("SELECT value FROM " + table + " ORDER BY value").Query(func(rows pgx.Rows) (err error) {
				values, err = pgx.CollectRows(rows, pgx.RowTo[int])
				return err
			})
			return batch
		}))
		assert.EqualValues(t, 2, inserted)
		assert.Equal(t, []int{1, 2}, values)
	})

	for _, tc := range []struct {
		name           string
		disableRetries bool
		alwaysRetry    bool
		wantAttempts   int
		wantRows       int
	}{
		{name: "retries the entire batch", wantAttempts: 2, wantRows: 1},
		{name: "stops at the retry limit", alwaysRetry: true, wantAttempts: 3},
		{name: "honors disabled retries", disableRetries: true, wantAttempts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			pool := newIntegrationPool(t, 1, WithMaxRetries(2))
			table := newTable(t, pool)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			if tc.disableRetries {
				ctx = WithDisableRetries(ctx)
			}
			var attempts int
			err := pool.SendBatchFunc(ctx, func() *pgx.Batch {
				attempts++
				shouldFail := attempts == 1 || tc.alwaysRetry

				// Retry errors are only injected into explicit transactions.
				// The failed attempt leaves an aborted transaction behind for the pool to roll back.
				batch := &pgx.Batch{}
				batch.Queue("SET inject_retry_errors_enabled = " + strconv.FormatBool(shouldFail))
				batch.Queue("BEGIN")
				batch.Queue("INSERT INTO " + table + " VALUES (1)")
				batch.Queue("COMMIT")
				return batch
			})
			if tc.wantRows == 1 {
				require.NoError(t, err)
			} else {
				var pgErr *pgconn.PgError
				require.ErrorAs(t, err, &pgErr)
				assert.Equal(t, CrdbRetryErrCode, pgErr.Code)
			}
			if tc.alwaysRetry {
				var maxRetry *MaxRetryError
				require.ErrorAs(t, err, &maxRetry)
			}
			assert.Equal(t, tc.wantAttempts, attempts)
			assert.Equal(t, tc.wantRows, countRows(t, pool, table), "failed attempts must roll back their writes")
		})
	}

	t.Run("rolls back a transaction left open", func(t *testing.T) {
		t.Parallel()

		pool := newIntegrationPool(t, 1)
		table := newTable(t, pool)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		var attempts int
		err := pool.SendBatchFunc(ctx, func() *pgx.Batch {
			attempts++

			batch := &pgx.Batch{}
			batch.Queue("BEGIN")
			batch.Queue("INSERT INTO " + table + " VALUES (1)")
			return batch
		})
		require.ErrorIs(t, err, ErrBatchTxOpen)
		assert.Equal(t, 1, attempts)
		assert.Equal(t, 0, countRows(t, pool, table), "the open transaction must be rolled back")
	})

	t.Run("returns non-retryable errors", func(t *testing.T) {
		t.Parallel()

		pool := newIntegrationPool(t, 1)
		table := newTable(t, pool)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		var attempts int
		err := pool.SendBatchFunc(ctx, func() *pgx.Batch {
			attempts++

			batch := &pgx.Batch{}
			batch.Queue("INSERT INTO " + table + " VALUES (1)")
			batch.Queue("INSERT INTO " + table + " VALUES ('not a number')")
			return batch
		})
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		assert.Equal(t, 1, attempts)
		assert.Equal(t, 0, countRows(t, pool, table), "the implicit transaction must be rolled back")
	})
}

func TestIntegrationNodeConnectionBalancer_Rebalance(t *testing.T) {
	t.Parallel()

	tracker, err := NewNodeHealthTracker(&pgx.ConnConfig{})
	require.NoError(t, err)
	pool := newIntegrationPool(t, 4, WithHealthTracker(tracker))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	conns := make([]*pgxpool.Conn, 0, 4)
	original := make([]*pgx.Conn, 0, 4)
	for range 4 {
		conn, err := pool.Acquire(ctx)
		require.NoError(t, err)
		t.Cleanup(conn.Release)
		conns = append(conns, conn)
		original = append(original, conn.Conn())
	}
	node := pool.NodeID(original[0])
	require.NotZero(t, node)
	for _, conn := range original {
		require.Equal(t, node, pool.NodeID(conn), "run this test against a single gateway")
	}
	for _, conn := range conns {
		conn.Release()
	}
	// pgx runs AfterRelease asynchronously; this waits for real connection lifecycle work.
	require.Eventually(t, func() bool {
		return pool.Stat().IdleConns() == 4
	}, 5*time.Second, 10*time.Millisecond)

	for range 3 {
		tracker.SetStatus(node, false)
	}
	require.False(t, tracker.IsHealthy(node))
	balancer := NewNodeConnectionBalancer().(*nodeConnectionBalancer)
	t.Cleanup(balancer.ticker.Stop)
	balancer.Rebalance(ctx, pool)
	require.Eventually(t, func() bool {
		return pool.Stat().TotalConns() == 0
	}, 5*time.Second, 10*time.Millisecond)

	var value int
	require.NoError(t, pool.QueryRowFunc(ctx, func(_ context.Context, row pgx.Row) error {
		return row.Scan(&value)
	}, "SELECT 1"))
	assert.Equal(t, 1, value)
	assert.True(t, tracker.IsHealthy(node), "a replacement connection restores node health")
}
