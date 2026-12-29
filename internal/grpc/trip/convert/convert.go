package convert

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/505Eclypsia/template/internal/domain/trip"
	tripv1 "github.com/505Eclypsia/template/internal/generated/trip/v1"
	"github.com/505Eclypsia/template/internal/model"
)

func StatusToProto(s domain.Status) tripv1.TripStatus {
	switch s {
	case domain.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domain.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

func ProtoToStatus(s tripv1.TripStatus) domain.Status {
	switch s {
	case tripv1.TripStatus_TRIP_STATUS_ACTIVE:
		return domain.StatusActive
	case tripv1.TripStatus_TRIP_STATUS_COMPLETED:
		return domain.StatusCompleted
	default:
		return ""
	}
}

func TimeToProto(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t.UTC())
}

func TimePtrToProto(t *time.Time) *timestamppb.Timestamp {
	if t == nil || t.IsZero() {
		return nil
	}
	return timestamppb.New(t.UTC())
}

func ProtoToTime(ts *timestamppb.Timestamp) time.Time {
	if ts == nil || !ts.IsValid() {
		return time.Time{}
	}
	return ts.AsTime().UTC()
}

func ProtoToTimePtr(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil || !ts.IsValid() {
		return nil
	}
	t := ts.AsTime().UTC()
	if t.IsZero() {
		return nil
	}
	return &t
}

func TripToProto(t *model.Trip) *tripv1.Trip {
	if t == nil {
		return nil
	}
	return &tripv1.Trip{
		Id:       t.ID.String(),
		UserId:   t.UserID.String(),
		DriverId: t.DriverID.String(),
		StartPoint: &tripv1.Coordinates{
			Latitude:  t.StartLatitude,
			Longitude: t.StartLongitude,
		},
		EndPoint: &tripv1.Coordinates{
			Latitude:  t.EndLatitude,
			Longitude: t.EndLongitude,
		},
		Price:          t.Price,
		Status:         StatusToProto(t.Status),
		StartedAt:      TimeToProto(t.StartedAt),
		FinishedAt:     TimePtrToProto(t.FinishedAt),
		LastPositionAt: TimePtrToProto(t.LastPositionAt),
	}
}

func ProtoToTrip(p *tripv1.Trip) (*model.Trip, error) {
	if p == nil {
		return nil, nil
	}

	id, err := uuid.Parse(p.GetId())
	if err != nil {
		return nil, fmt.Errorf("parse trip id: %w", err)
	}
	userID, err := uuid.Parse(p.GetUserId())
	if err != nil {
		return nil, fmt.Errorf("parse user id: %w", err)
	}
	driverID, err := uuid.Parse(p.GetDriverId())
	if err != nil {
		return nil, fmt.Errorf("parse driver id: %w", err)
	}

	var startLat, startLon, endLat, endLon float64
	if sp := p.GetStartPoint(); sp != nil {
		startLat = sp.GetLatitude()
		startLon = sp.GetLongitude()
	}
	if ep := p.GetEndPoint(); ep != nil {
		endLat = ep.GetLatitude()
		endLon = ep.GetLongitude()
	}

	return &model.Trip{
		ID:             id,
		UserID:         userID,
		DriverID:       driverID,
		StartLatitude:  startLat,
		StartLongitude: startLon,
		EndLatitude:    endLat,
		EndLongitude:   endLon,
		Price:          p.GetPrice(),
		Status:         ProtoToStatus(p.GetStatus()),
		StartedAt:      ProtoToTime(p.GetStartedAt()),
		FinishedAt:     ProtoToTimePtr(p.GetFinishedAt()),
		LastPositionAt: ProtoToTimePtr(p.GetLastPositionAt()),
	}, nil
}

func PositionToProto(p *model.TripPosition) *tripv1.Position {
	if p == nil {
		return nil
	}
	return &tripv1.Position{
		Id:     p.ID,
		TripId: p.TripID.String(),
		Coordinates: &tripv1.Coordinates{
			Latitude:  p.Latitude,
			Longitude: p.Longitude,
		},
		RecordedAt: TimeToProto(p.RecordedAt),
	}
}

func ProtoToPosition(p *tripv1.Position) (*model.TripPosition, error) {
	if p == nil {
		return nil, nil
	}
	tripID, err := uuid.Parse(p.GetTripId())
	if err != nil {
		return nil, fmt.Errorf("parse trip id: %w", err)
	}

	var lat, lon float64
	if c := p.GetCoordinates(); c != nil {
		lat = c.GetLatitude()
		lon = c.GetLongitude()
	}

	return &model.TripPosition{
		ID:         p.GetId(),
		TripID:     tripID,
		Latitude:   lat,
		Longitude:  lon,
		RecordedAt: ProtoToTime(p.GetRecordedAt()),
	}, nil
}

func PositionsToProto(items []model.TripPosition) []*tripv1.Position {
	out := make([]*tripv1.Position, 0, len(items))
	for i := range items {
		out = append(out, PositionToProto(&items[i]))
	}
	return out
}
