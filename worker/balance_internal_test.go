package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFilterPeerWorkersDropsUnknownWorkers(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	known := NewRun(logger, "w1", "g", nil, func(context.Context) error { return nil })

	peers := filterPeerWorkers(
		[]Peer{{Name: "p1", Workers: []string{"w1", "other", ""}}},
		[]Worker{known},
	)
	require.Equal(t, []Peer{{Name: "p1", Workers: []string{"w1"}}}, peers)
}

func TestSplitWorkers(t *testing.T) {
	require.Empty(t, splitWorkers(""))
	require.Equal(t, []string{"a", "b"}, splitWorkers("a,b"))
}

func TestFailedRunDoesNotStopTheNextOne(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	release := make(chan struct{})
	var runs atomic.Int32
	w := NewRun(logger, "w", "g", nil, func(ctx context.Context) error {
		if runs.Add(1) == 1 {
			// the first execution only reports its failure after being replaced
			<-ctx.Done()
			<-release
			return errors.New("late failure")
		}
		<-ctx.Done()
		return nil
	})

	_, err := w.Start(t.Context())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return runs.Load() == 1 }, time.Second, time.Millisecond)

	w.Stop(t.Context())
	_, err = w.Start(t.Context())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return runs.Load() == 2 }, time.Second, time.Millisecond)

	close(release)
	time.Sleep(50 * time.Millisecond)
	require.True(t, w.IsRunning(), "the failure of a previous execution must not stop the current one")
}
