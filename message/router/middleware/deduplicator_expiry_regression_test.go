package middleware

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill/message"
)

// The old handler remains on the call stack while a successor reservation is
// created and its handler returns. Calling cleanOut directly is the controlled
// expiration seam, so the ordering does not depend on timer or scheduler races.
func TestDeduplicator_ExpiredAttemptDoesNotForgetNewReservation(t *testing.T) {
	for _, failure := range []string{"error", "panic"} {
		t.Run(failure, func(t *testing.T) {
			window := time.Hour
			repository, err := NewMapExpiringKeyRepository(window)
			if err != nil {
				t.Fatal(err)
			}
			repo := repository.(*mapExpiringKeyRepository)
			d := &Deduplicator{Repository: repository}
			oldFailure := errors.New("first attempt failed")
			var got []string
			var wrapped message.HandlerFunc
			wrapped = d.Middleware(func(msg *message.Message) ([]*message.Message, error) {
				got = append(got, msg.UUID)
				if msg.UUID == "old" {
					// Expire only the old reservation before the successor runs.
					repo.cleanOut(time.Now().Add(2 * window))
					if _, err := wrapped(message.NewMessage("successor", []byte("same payload"))); err != nil {
						t.Fatalf("successor returned error: %v", err)
					}
					if failure == "panic" {
						panic(oldFailure)
					}
					return nil, oldFailure
				}
				return nil, nil
			})
			if failure == "panic" {
				func() {
					defer func() {
						if recovered := recover(); recovered != oldFailure {
							t.Errorf("old panic: got %v, want %v", recovered, oldFailure)
						}
					}()
					_, _ = wrapped(message.NewMessage("old", []byte("same payload")))
				}()
			} else {
				if _, err := wrapped(message.NewMessage("old", []byte("same payload"))); !errors.Is(err, oldFailure) {
					t.Fatalf("old error: got %v, want %v", err, oldFailure)
				}
			}
			if !reflect.DeepEqual(got, []string{"old", "successor"}) {
				t.Fatalf("expiration must allow the successor: invoked %v", got)
			}
			if _, err := wrapped(message.NewMessage("third", []byte("same payload"))); err != nil {
				t.Fatalf("third delivery returned unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, []string{"old", "successor"}) {
				t.Fatalf("new reservation was lost: invoked %v", got)
			}
		})
	}
}

// The repository can also receive reservations through IsDuplicate directly,
// and multiple Deduplicators can share it. Neither path may lose a newer key
// because an earlier middleware invocation failed.
func TestDeduplicator_ExpiredAttemptDoesNotForgetSharedRepositoryReservation(t *testing.T) {
	window := time.Hour
	repository, err := NewMapExpiringKeyRepository(window)
	if err != nil {
		t.Fatal(err)
	}
	repo := repository.(*mapExpiringKeyRepository)
	keyFactory := func(*message.Message) (string, error) { return "key", nil }
	d1 := &Deduplicator{Repository: repository, KeyFactory: keyFactory}
	d2 := &Deduplicator{Repository: repository, KeyFactory: keyFactory}
	oldFailure := errors.New("old handler failed")

	old := d1.Middleware(func(msg *message.Message) ([]*message.Message, error) {
		repo.cleanOut(time.Now().Add(2 * window))
		duplicate, err := repository.IsDuplicate(msg.Context(), "key")
		if err != nil || duplicate {
			t.Fatalf("direct successor reservation: duplicate = %v, error = %v", duplicate, err)
		}
		return nil, oldFailure
	})
	if _, err := old(message.NewMessage("old", nil)); !errors.Is(err, oldFailure) {
		t.Fatalf("old error: got %v, want %v", err, oldFailure)
	}

	processed := 0
	other := d2.Middleware(func(msg *message.Message) ([]*message.Message, error) {
		processed++
		return nil, nil
	})
	if _, err := other(message.NewMessage("duplicate", nil)); err != nil {
		t.Fatal(err)
	}
	if processed != 0 {
		t.Fatal("new reservation was lost across shared Deduplicators")
	}

	// Explicit Forget remains unconditional, unlike handler rollback.
	if err := repository.(KeyForgetter).Forget(context.Background(), "key"); err != nil {
		t.Fatal(err)
	}
	if _, err := other(message.NewMessage("after explicit Forget", nil)); err != nil {
		t.Fatal(err)
	}
	if processed != 1 {
		t.Fatalf("expected explicit Forget to allow processing, got %d calls", processed)
	}
}
