package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

func (t *TripRepo) LockCommand(ctx context.Context, commandID uuid.UUID) error {
	_, err := t.exec(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", commandID.String())
	if err != nil {
		return fmt.Errorf("lock command: %w", err)
	}
	return nil
}

func (t *TripRepo) HasProcessedCommand(ctx context.Context, commandID uuid.UUID) (bool, error) {
	var exists bool
	err := t.queryRow(ctx, "SELECT EXISTS(SELECT 1 FROM processed_commands WHERE command_id = $1)", commandID).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("check processed command: %w", err)
	}
	return exists, nil
}

func (t *TripRepo) TryMarkCommandProcessed(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	query, args, err := psql.Insert("processed_commands").
		Columns("command_id", "trip_id").
		Values(commandID, tripID).
		Suffix("ON CONFLICT (command_id) DO NOTHING").
		ToSql()
	if err != nil {
		return false, fmt.Errorf("build mark processed command query: %w", err)
	}

	tag, err := t.exec(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("mark command processed: %w", err)
	}

	return tag.RowsAffected() == 0, nil
}
