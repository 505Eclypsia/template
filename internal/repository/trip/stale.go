package trip

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/505Eclypsia/template/internal/infra/postgres/transaction"
	"github.com/505Eclypsia/template/internal/model"
)

const listStaleTripsSQL = `
SELECT id, driver_id, COALESCE(last_position_at, started_at) AS last_activity_at
FROM trips
WHERE status = 'active'
  AND COALESCE(last_position_at, started_at) < now() - make_interval(secs => $1)
ORDER BY COALESCE(last_position_at, started_at) ASC, id ASC`

const listStaleTripsBatchFirstSQL = `
SELECT id, driver_id, COALESCE(last_position_at, started_at) AS last_activity_at
FROM trips
WHERE status = 'active'
  AND COALESCE(last_position_at, started_at) < now() - make_interval(secs => $1)
ORDER BY COALESCE(last_position_at, started_at) ASC, id ASC
LIMIT $2`

const listStaleTripsBatchNextSQL = `
SELECT id, driver_id, COALESCE(last_position_at, started_at) AS last_activity_at
FROM trips
WHERE status = 'active'
  AND COALESCE(last_position_at, started_at) < now() - make_interval(secs => $1)
  AND (COALESCE(last_position_at, started_at), id) > ($2, $3)
ORDER BY COALESCE(last_position_at, started_at) ASC, id ASC
LIMIT $4`

func (t *TripRepo) ListStaleTrips(ctx context.Context, staleAfter time.Duration) ([]model.StaleTrip, error) {
	queryCtx, cancel := t.withTimeout(ctx)
	defer cancel()

	rows, err := t.queryStaleRows(ctx, queryCtx, listStaleTripsSQL, staleAfter.Seconds())
	if err != nil {
		return nil, fmt.Errorf("list stale trips: %w", err)
	}
	return scanStaleTrips(rows)
}

func (t *TripRepo) ListStaleTripsBatch(
	ctx context.Context,
	staleAfter time.Duration,
	cursor *model.StaleTripCursor,
	limit int,
) ([]model.StaleTrip, error) {
	if limit < 1 {
		return nil, errors.New("list stale trips batch: limit must be positive")
	}

	queryCtx, cancel := t.withTimeout(ctx)
	defer cancel()

	secs := staleAfter.Seconds()
	var (
		rows pgx.Rows
		err  error
	)
	if cursor == nil {
		rows, err = t.queryStaleRows(ctx, queryCtx, listStaleTripsBatchFirstSQL, secs, limit)
	} else {
		rows, err = t.queryStaleRows(
			ctx,
			queryCtx,
			listStaleTripsBatchNextSQL,
			secs,
			cursor.LastActivityAt,
			cursor.TripID,
			limit,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list stale trips batch: %w", err)
	}
	return scanStaleTrips(rows)
}

func (t *TripRepo) queryStaleRows(
	ctx, queryCtx context.Context,
	query string,
	args ...any,
) (pgx.Rows, error) {
	if tx, ok := transaction.FromContext(ctx); ok {
		return tx.Query(queryCtx, query, args...)
	}
	return t.pool.Query(queryCtx, query, args...)
}

func scanStaleTrips(rows pgx.Rows) ([]model.StaleTrip, error) {
	defer rows.Close()

	var result []model.StaleTrip
	for rows.Next() {
		var st model.StaleTrip
		if err := rows.Scan(&st.TripID, &st.DriverID, &st.LastActivityAt); err != nil {
			return nil, fmt.Errorf("scan stale trip: %w", err)
		}
		result = append(result, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate stale trips: %w", err)
	}
	return result, nil
}
