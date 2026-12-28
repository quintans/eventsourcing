package eventsourcing

import (
	"errors"
	"strings"

	"github.com/quintans/faults"
)

// MaxIdempotencyKeySize is the maximum size, in bytes, of an idempotency key.
const MaxIdempotencyKeySize = 255

// ErrInvalidIdempotencyKey is returned for an idempotency key that is blank or too long.
var ErrInvalidIdempotencyKey = errors.New("invalid idempotency key")

type updateOptions struct {
	idempotent     bool
	idempotencyKey string
}

// UpdateOption configures one call to Update.
type UpdateOption func(*updateOptions)

// WithIdempotencyKey applies a change at most once for each key and aggregate.
//
// The key is saved with the events, in the same transaction, for as long as they exist. If the aggregate already has
// the key, Update returns without calling the handler function.
//
// Use a key that is the same in every attempt and unique to the change. To handle an event, combine the name of
// the process with the ID of the event, eg: "shipping/"+event.ID. Reusing a key for another change silently skips it.
// An event that is replaced by a migration is delivered again with another ID. If that can happen, use what the change
// is for instead, eg: "shipping/"+orderID+"/request".
// The key is not changed by Forget, so it must not have personal data.
//
// Simultaneous calls can still return ErrConcurrentModification. Try again with the same key.
// If the handler function does not produce events the key is not saved, and the next call runs it again.
func WithIdempotencyKey(key string) UpdateOption {
	return func(o *updateOptions) {
		o.idempotent = true
		o.idempotencyKey = key
	}
}

func (o updateOptions) validate() error {
	if !o.idempotent {
		return nil
	}
	if strings.TrimSpace(o.idempotencyKey) == "" {
		return faults.Errorf("the key is blank: %w", ErrInvalidIdempotencyKey)
	}
	if len(o.idempotencyKey) > MaxIdempotencyKeySize {
		return faults.Errorf("the key has %d bytes and the maximum is %d: %w", len(o.idempotencyKey), MaxIdempotencyKeySize, ErrInvalidIdempotencyKey)
	}
	return nil
}
