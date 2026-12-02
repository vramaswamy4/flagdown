package service

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	pb "flagdown/shared/proto/trip"
	"fmt"
	"log"
	"time"
)

// RecordOffer notes which driver a trip was offered to and when, so their
// answer can be checked and an unanswered offer can time out.
func (s *service) RecordOffer(ctx context.Context, tripID, driverID string) error {
	_, err := s.repo.UpdateTrip(ctx, tripID, func(t *domain.TripModel) error {
		return t.RecordOffer(driverID, s.now())
	})
	return err
}

// AcceptOffer assigns the driver if the trip is still offered to them, and
// tells the rider.
//
// Saving and announcing aren't atomic: if the announcement fails, the message
// is retried and finds the trip already assigned. So an accept for a trip
// already assigned to this same driver counts as done and is announced again.
// The rider hearing it twice is harmless; never hearing it is not.
func (s *service) AcceptOffer(ctx context.Context, tripID string, driver *pb.TripDriver) (*domain.TripModel, error) {
	trip, err := s.repo.UpdateTrip(ctx, tripID, func(t *domain.TripModel) error {
		return t.Accept(driver)
	})
	if errors.Is(err, domain.ErrStaleTransition) {
		current, getErr := s.repo.GetTrip(ctx, tripID)
		if getErr != nil || current.Status != domain.StatusDriverAssigned || current.Driver.GetId() != driver.GetId() {
			return nil, err
		}
		trip, err = current, nil
	}
	if err != nil {
		return nil, err
	}
	if err := s.events.DriverAssigned(ctx, trip); err != nil {
		return nil, fmt.Errorf("announce driver for trip %s: %w", tripID, err)
	}
	return trip, nil
}

// DeclineOffer puts the trip back to looking for a driver, with this one
// excluded, and asks the driver service to match again.
func (s *service) DeclineOffer(ctx context.Context, tripID, driverID string) error {
	trip, err := s.repo.UpdateTrip(ctx, tripID, func(t *domain.TripModel) error {
		return t.Decline(driverID)
	})
	if err != nil {
		return err
	}
	if err := s.events.DriverNotInterested(ctx, trip); err != nil {
		return fmt.Errorf("re-match trip %s: %w", tripID, err)
	}
	return nil
}

// CompletePayment records a paid Checkout session and ends the trip, then tells
// the rider. Like AcceptOffer, a payment already recorded for this same session
// counts as done and is announced again, in case the first announcement failed.
func (s *service) CompletePayment(ctx context.Context, tripID string, payment domain.PaymentModel) (*domain.TripModel, error) {
	payment.PaidAt = s.now()
	trip, err := s.repo.UpdateTrip(ctx, tripID, func(t *domain.TripModel) error {
		return t.Complete(payment)
	})
	if errors.Is(err, domain.ErrStaleTransition) {
		current, getErr := s.repo.GetTrip(ctx, tripID)
		if getErr != nil || current.Status != domain.StatusCompleted || current.Payment.SessionID != payment.SessionID {
			return nil, err
		}
		trip, err = current, nil
	}
	if err != nil {
		return nil, err
	}
	if err := s.events.TripCompleted(ctx, trip); err != nil {
		return nil, fmt.Errorf("announce completed trip %s: %w", tripID, err)
	}
	return trip, nil
}

func (s *service) MarkNoDriversFound(ctx context.Context, tripID string) error {
	_, err := s.repo.UpdateTrip(ctx, tripID, func(t *domain.TripModel) error {
		return t.MarkNoDriversFound()
	})
	return err
}

// ExpireOffers treats every offer older than timeout as declined, so a driver
// who never answers doesn't hold the trip forever.
func (s *service) ExpireOffers(ctx context.Context, timeout time.Duration) {
	trips, err := s.repo.ExpiredOffers(ctx, s.now().Add(-timeout))
	if err != nil {
		log.Printf("list expired offers: %v", err)
		return
	}
	for _, t := range trips {
		err := s.DeclineOffer(ctx, t.ID.Hex(), t.OfferedDriverID)
		switch {
		case err == nil:
			log.Printf("trip %s: offer to %s timed out", t.ID.Hex(), t.OfferedDriverID)
		case errors.Is(err, domain.ErrStaleTransition):
			// The driver answered between the listing and the update.
		default:
			log.Printf("trip %s: expire offer: %v", t.ID.Hex(), err)
		}
	}
}
