package domainerror_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/505Eclypsia/template/internal/domain/trip"
	"github.com/505Eclypsia/template/internal/grpc/domainerror"
)

func TestToStatus(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		wantCode    codes.Code
		wantMessage string
		notContains string
	}{
		{
			name:        "validation error",
			err:         &domain.ValidationError{Field: "trip_id", Message: "invalid uuid"},
			wantCode:    codes.InvalidArgument,
			wantMessage: "invalid trip_id: invalid uuid",
		},
		{
			name:     "trip not found",
			err:      fmt.Errorf("wrapped: %w", domain.ErrTripNotFound),
			wantCode: codes.NotFound,
		},
		{
			name:     "trip completed",
			err:      domain.ErrTripCompleted,
			wantCode: codes.FailedPrecondition,
		},
		{
			name:     "driver busy",
			err:      domain.ErrDriverBusy,
			wantCode: codes.AlreadyExists,
		},
		{
			name:     "idempotency conflict",
			err:      domain.ErrIdempotencyConflict,
			wantCode: codes.AlreadyExists,
		},
		{
			name:        "internal error hides details",
			err:         errors.New("pgx: secret connection string"),
			wantCode:    codes.Internal,
			wantMessage: "internal server error",
			notContains: "secret",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st, ok := status.FromError(domainerror.ToStatus(tt.err))
			assert.True(t, ok)
			assert.Equal(t, tt.wantCode, st.Code())
			if tt.wantMessage != "" {
				assert.Equal(t, tt.wantMessage, st.Message())
			}
			if tt.notContains != "" {
				assert.NotContains(t, st.Message(), tt.notContains)
			}
		})
	}
}
