//go:generate mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripcommands

import (
	"context"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/505Eclypsia/template/internal/model"
)

type (
	createTripUseCase interface {
		CreateFromCommand(ctx context.Context, commandID uuid.UUID, trip *model.Trip) (*model.Trip, bool, error)
	}

	dlqSender interface {
		SendToDLQ(ctx context.Context, src *kgo.Record, reason string, cause error) error
	}

	metrics interface {
		IncCommandsConsumed(ctx context.Context, result string)
	}
)
