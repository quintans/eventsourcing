package integration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/util/ids"
)

// TrackedConsumer is a consumer that can tell what was consumed.
type TrackedConsumer interface {
	PositionedConsumer
	projection.Tracker
}

// Tracking checks what a consumer tells about the messages consumed by a projection.
// The function publish waits for the message to be in the bus, and expire removes all the messages.
func Tracking(t *testing.T, newConsumer func(context.Context) TrackedConsumer, publish func(kind string), expire func()) {
	t.Helper()

	const name = "tracked"
	ctx := t.Context()
	running, other := newConsumer(ctx), newConsumer(ctx)
	end := func() string {
		t.Helper()
		e, err := other.End(ctx)
		require.NoError(t, err)
		return e
	}
	consumed := func(c TrackedConsumer, end string) bool {
		t.Helper()
		ok, err := c.Consumed(ctx, name, end)
		require.NoError(t, err)
		return ok
	}
	requireConsumed := func(c TrackedConsumer, end string) {
		t.Helper()
		require.Eventually(t, func() bool { return consumed(c, end) }, 20*time.Second, 100*time.Millisecond)
	}

	position, err := running.Position(ctx, 0)
	require.NoError(t, err)
	publish("e1")
	first := end()
	require.False(t, consumed(running, first), "it did not start")

	stuck := make(chan struct{})
	lost := make(chan error, 1)
	require.NoError(t, running.StartConsumer(ctx, nil, name, func(_ context.Context, e *sink.Message[ids.AggID], _ uint32, _ uint64) error {
		if e.Kind == "e2" {
			select {
			case <-stuck:
			default:
				return errors.New("read model is down")
			}
		}
		return nil
	}, projection.WithStartPosition[ids.AggID](position), projection.WithLostHandler[ids.AggID](func(err error) { lost <- err })))

	requireConsumed(running, first)
	requireConsumed(other, first)
	publish("e2")
	second := end()
	time.Sleep(2 * time.Second)
	require.False(t, consumed(running, second))
	require.False(t, consumed(other, second))
	require.True(t, consumed(running, first))
	close(stuck)
	requireConsumed(running, second)
	requireConsumed(other, second)

	// what is removed after being consumed does not matter
	expire()
	require.True(t, consumed(running, end()))
	publish("e3")
	requireConsumed(running, end())
	requireConsumed(other, end())
	require.Empty(t, lost)
}
