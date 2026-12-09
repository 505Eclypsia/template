package create

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"time"

	domain "github.com/505Eclypsia/template/internal/domain/trip"
	"github.com/505Eclypsia/template/internal/generated/api"
	dE "github.com/505Eclypsia/template/internal/http/domainerror"
)

type Coordinates struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type CreateTripPositionJSONRequestBody struct {
	Coordinates *Coordinates `json:"coordinates"`
	RecordedAt  *time.Time   `json:"recorded_at"`
}

type Handler struct {
	useCase useCase
	logger  *slog.Logger
}

func New(useCase useCase, logger *slog.Logger) *Handler {
	return &Handler{useCase: useCase, logger: logger}
}

func (h *Handler) CreateTripPosition(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		dE.WriteAndLog(w, r, h.logger, "create trip position", err)
		return
	}
	var req CreateTripPositionJSONRequestBody
	if err := json.Unmarshal(rawBody, &req); err != nil {
		dE.WriteAndLog(w, r, h.logger, "create trip position", &domain.ValidationError{
			Field:   "body",
			Message: "invalid request body: " + err.Error(),
		})
		return
	}

	err = h.validate(&req)
	if err != nil {
		dE.WriteAndLog(w, r, h.logger, "create trip position", err)
		return
	}

	tripPositionModel := convertJSONToModel(&req, tripID)

	createdTripPositionModel, err := h.useCase.Create(r.Context(), &tripPositionModel)
	if err != nil {
		dE.WriteAndLog(w, r, h.logger, "create trip position", err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)

	resp := convertModelToJSON(createdTripPositionModel)
	_ = json.NewEncoder(w).Encode(resp)
}

const errMsgRequired = "is required"

func (h *Handler) validate(req *CreateTripPositionJSONRequestBody) error {
	switch {
	case req.Coordinates == nil:
		return &domain.ValidationError{Field: "coordinates", Message: errMsgRequired}
	case req.Coordinates.Latitude == nil:
		return &domain.ValidationError{Field: "coordinates.latitude", Message: errMsgRequired}
	case req.Coordinates.Longitude == nil:
		return &domain.ValidationError{Field: "coordinates.longitude", Message: errMsgRequired}
	case req.RecordedAt == nil:
		return &domain.ValidationError{Field: "recorded_at", Message: errMsgRequired}
	}
	return nil
}
