//go:build integration

package container

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type trackedCloser struct {
	c    closer
	done chan struct{}
}

func (tc trackedCloser) Close() {
	defer close(tc.done)
	tc.c.Close()
}

func TestShutdownComponents_RealBusyPgxPoolRespectsDeadline(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		//nolint:gosec // учебный локальный DSN для интеграционных тестов
		dsn = "postgres://tripgo:tripgo@localhost:23032/tripgo?sslmode=disable"
	}

	pool, err := pgxpool.New(context.Background(), dsn)
	require.NoError(t, err)

	conn, err := pool.Acquire(context.Background())
	require.NoError(t, err)

	poolDone := make(chan struct{})
	t.Cleanup(func() {
		conn.Release()
		<-poolDone
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	err = shutdownComponents(
		ctx,
		&fakeServer{},
		&fakeServer{},
		&fakeWorker{},
		&fakeWorker{},
		&fakeCloser{},
		&fakeCloser{},
		trackedCloser{c: pool, done: poolDone},
		func(_ context.Context) error { return nil },
	)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 500*time.Millisecond)
}
