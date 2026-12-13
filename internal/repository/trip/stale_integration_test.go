//go:build integration

package trip_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/505Eclypsia/template/internal/model"
	repoTrip "github.com/505Eclypsia/template/internal/repository/trip"
)

func integrationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		//nolint:gosec // учебный локальный DSN для интеграционных тестов
		dsn = "postgres://tripgo:tripgo@localhost:22032/tripgo?sslmode=disable"
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func insertTrip(
	t *testing.T, pool *pgxpool.Pool,
	status string, startedAt time.Time, lastPositionAt *time.Time,
) uuid.UUID {
	t.Helper()

	id := uuid.New()
	var finishedAt *time.Time
	if status == "completed" {
		f := startedAt.Add(time.Minute)
		finishedAt = &f
	}

	_, err := pool.Exec(context.Background(), `
		INSERT INTO trips (id, user_id, driver_id, start_latitude, start_longitude,
		                   end_latitude, end_longitude, price, status, started_at,
		                   finished_at, last_position_at)
		VALUES ($1, $2, $3, 59.93, 30.31, 59.92, 30.36, 100, $4, $5, $6, $7)`,
		id, uuid.New(), uuid.New(), status, startedAt, finishedAt, lastPositionAt)
	require.NoError(t, err)

	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM trips WHERE id = $1`, id)
	})
	return id
}

func TestRepository_ListStaleTrips(t *testing.T) {
	ctx := context.Background()
	pool := integrationPool(t)
	repo := repoTrip.NewTripRepo(pool, 3*time.Second)

	now := time.Now()
	old := now.Add(-10 * time.Minute)
	fresh := now.Add(-5 * time.Second)

	noPositions := insertTrip(t, pool, "active", old, nil)                       // координат не было, started_at давно
	stalePosition := insertTrip(t, pool, "active", old.Add(-time.Hour), &old)    // последняя координата давно
	freshPosition := insertTrip(t, pool, "active", old.Add(-time.Hour), &fresh)  // свежая координата
	justStarted := insertTrip(t, pool, "active", fresh, nil)                     // только что начата
	completed := insertTrip(t, pool, "completed", old.Add(-time.Hour), &old)     // завершена
	completedNoPos := insertTrip(t, pool, "completed", old.Add(-time.Hour), nil) // завершена, координат не было

	got, err := repo.ListStaleTrips(ctx, time.Minute)
	require.NoError(t, err)

	ids := make(map[uuid.UUID]int, len(got))
	for i, s := range got {
		ids[s.TripID] = i
	}

	require.Contains(t, ids, noPositions)
	require.Contains(t, ids, stalePosition)
	require.NotContains(t, ids, freshPosition)
	require.NotContains(t, ids, justStarted)
	require.NotContains(t, ids, completed)
	require.NotContains(t, ids, completedNoPos)

	for i := 1; i < len(got); i++ {
		require.False(t, got[i].LastActivityAt.Before(got[i-1].LastActivityAt),
			"выборка должна быть отсортирована от самых давно молчащих")
	}
}

func TestRepository_ListStaleTripsBatch_EqualTimestampsAcrossBoundary(t *testing.T) {
	ctx := context.Background()
	pool := integrationPool(t)
	repo := repoTrip.NewTripRepo(pool, 3*time.Second)

	sameActivity := time.Now().Add(-15 * time.Minute).UTC().Truncate(time.Microsecond)
	startedAt := sameActivity.Add(-time.Hour)

	expected := make(map[uuid.UUID]struct{}, 5)
	for i := 0; i < 5; i++ {
		id := insertTrip(t, pool, "active", startedAt, &sameActivity)
		expected[id] = struct{}{}
	}
	completed := insertTrip(t, pool, "completed", startedAt, &sameActivity)
	freshAt := time.Now().Add(-5 * time.Second).UTC().Truncate(time.Microsecond)
	fresh := insertTrip(t, pool, "active", startedAt, &freshAt)

	_, err := repo.ListStaleTripsBatch(ctx, time.Minute, nil, 0)
	require.Error(t, err)

	const batchSize = 2
	seen := make(map[uuid.UUID]int)
	var all []model.StaleTrip
	var cursor *model.StaleTripCursor
	batches := 0

	for {
		batch, err := repo.ListStaleTripsBatch(ctx, time.Minute, cursor, batchSize)
		require.NoError(t, err)
		batches++
		require.LessOrEqual(t, len(batch), batchSize)

		for _, item := range batch {
			seen[item.TripID]++
			all = append(all, item)
		}

		if len(batch) < batchSize {
			break
		}
		last := batch[len(batch)-1]
		cursor = &model.StaleTripCursor{
			LastActivityAt: last.LastActivityAt,
			TripID:         last.TripID,
		}
	}

	require.GreaterOrEqual(t, batches, 3)
	for id := range expected {
		require.Equal(t, 1, seen[id], "поездка %s должна быть прочитана ровно один раз", id)
	}
	require.Zero(t, seen[completed])
	require.Zero(t, seen[fresh])

	for i := 1; i < len(all); i++ {
		prev, cur := all[i-1], all[i]
		if prev.LastActivityAt.Equal(cur.LastActivityAt) {
			require.Less(t, prev.TripID.String(), cur.TripID.String(),
				"при одинаковом времени порядок между батчами должен идти по id")
			continue
		}
		require.True(t, prev.LastActivityAt.Before(cur.LastActivityAt))
	}
}

func TestRepository_ListStaleTripsBatch_ContinuationUsesIndexScan(t *testing.T) {
	ctx := context.Background()
	pool := integrationPool(t)

	ts := time.Now().Add(-30 * time.Minute).UTC().Truncate(time.Microsecond)
	testUserID := uuid.New()
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM trips WHERE user_id = $1`, testUserID)
	})

	_, err := pool.Exec(ctx, `
		INSERT INTO trips (id, user_id, driver_id, start_latitude, start_longitude,
		                   end_latitude, end_longitude, price, status, started_at, last_position_at)
		SELECT gen_random_uuid(), $1, gen_random_uuid(), 59.93, 30.31, 59.92, 30.36, 100, 'active',
		       $2, $3::timestamptz + (gs * interval '1 millisecond')
		FROM generate_series(1, 3000) AS gs`,
		testUserID, ts.Add(-time.Hour), ts)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, `ANALYZE trips`)
	require.NoError(t, err)

	rows, err := pool.Query(ctx, `
		EXPLAIN (ANALYZE, FORMAT TEXT)
		SELECT id, driver_id, COALESCE(last_position_at, started_at) AS last_activity_at
		FROM trips
		WHERE status = 'active'
		  AND COALESCE(last_position_at, started_at) < now() - make_interval(secs => $1)
		  AND (COALESCE(last_position_at, started_at), id) > ($2, $3)
		ORDER BY COALESCE(last_position_at, started_at) ASC, id ASC
		LIMIT $4`,
		60.0, ts.Add(500*time.Millisecond), uuid.Nil, 100,
	)
	require.NoError(t, err)
	defer rows.Close()

	var lines []string
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		lines = append(lines, line)
	}
	require.NoError(t, rows.Err())

	plan := strings.Join(lines, "\n")
	t.Logf("EXPLAIN (ANALYZE) continuation query:\n%s", plan)
	require.Contains(t, plan, "Index Scan")
	require.Contains(t, plan, "trips_active_last_activity_idx")
}
