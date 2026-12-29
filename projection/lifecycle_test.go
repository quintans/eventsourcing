package projection

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/dist"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
	"github.com/stretchr/testify/require"
)

type testLock struct {
	dist.Locker
	cancel context.CancelFunc
}

func (l *testLock) WaitForLock(ctx context.Context) (context.Context, error) {
	ctx, l.cancel = context.WithCancel(ctx)
	return ctx, nil
}
func (l *testLock) Unlock(context.Context) error { l.cancel(); return nil }

type testConsumer struct{ ctx context.Context }

func (*testConsumer) Topic() string { return "t" }
func (c *testConsumer) StartConsumer(ctx context.Context, _ *time.Time, _ string, _ ConsumerHandler[ulid.ULID], _ ...ConsumerOption[ulid.ULID]) error {
	c.ctx = ctx
	return nil
}

type testProjection struct{ options CatchUpOptions }

func (testProjection) Name() string                                     { return "p" }
func (p testProjection) CatchUpOptions() CatchUpOptions                 { return p.options }
func (testProjection) Handle(context.Context, Message[ulid.ULID]) error { return nil }

func (tokens resumeTokens) Put(_ context.Context, key, value string) error {
	token, err := ParseToken(value)
	tokens[key] = token
	return err
}

type replayRepo func(context.Context) ([]*eventsourcing.Event[ulid.ULID], error)

func (f replayRepo) GetEvents(ctx context.Context, _, _ eventid.EventID, _ int, _ store.Filter) ([]*eventsourcing.Event[ulid.ULID], error) {
	return f(ctx)
}

func TestConsumerOutlivesCatchupLock(t *testing.T) {
	for _, ready := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		tokens := resumeTokens{}
		if ready {
			tokens["p:t#1"] = Token{Done: true, EventID: eventid.New()}
		}
		consumer := &testConsumer{}
		repo := replayRepo(func(context.Context) ([]*eventsourcing.Event[ulid.ULID], error) {
			return []*eventsourcing.Event[ulid.ULID]{{ID: eventid.TimeOnly(time.Unix(1, 0))}}, nil
		})
		err := resume(ctx, slog.Default(), func(string) dist.Locker { return &testLock{} }, repo, "t", 1, consumer, testProjection{}, tokens, false, nil)
		require.NoError(t, err)
		require.True(t, tokens["p:t#1"].Done)
		require.NotNil(t, consumer.ctx)
		require.NoError(t, consumer.ctx.Err())
		cancel()
		require.ErrorIs(t, consumer.ctx.Err(), context.Canceled)
	}
}

func TestReplayCancelsPrefetchOnHandlerFailure(t *testing.T) {
	fetching := make(chan struct{})
	stopped := make(chan struct{})
	first := true
	repo := replayRepo(func(ctx context.Context) ([]*eventsourcing.Event[ulid.ULID], error) {
		if first {
			first = false
			return []*eventsourcing.Event[ulid.ULID]{{ID: eventid.New()}}, nil
		}
		close(fetching)
		<-ctx.Done()
		close(stopped)
		return nil, ctx.Err()
	})
	player := NewPlayer(repo, WithBatchSize[ulid.ULID](1))
	failure := errors.New("handler failed")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, _, err := player.Replay(ctx, func(context.Context, *sink.Message[ulid.ULID]) error { <-fetching; return failure }, eventid.Zero, eventid.Zero)
	require.ErrorIs(t, err, failure)
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("prefetch still running")
	}
}

func TestSinglePartitionWorker(t *testing.T) {
	factory := func(_ context.Context, key ResumeKey) Consumer[ulid.ULID] {
		require.Equal(t, uint32(1), key.Partition())
		return &testConsumer{}
	}
	workers, err := PartitionedCompetingWorkers(t.Context(), slog.Default(), nil, factory, "t", 1, nil, testProjection{}, 1, resumeTokens{})
	require.NoError(t, err)
	require.Len(t, workers, 1)
}

func TestOmittedGRPCFilter(t *testing.T) {
	require.Equal(t, store.Filter{}, pbFilterToFilter(nil))
}

type emptyWindowRepo struct {
	firstEnd, secondStart eventid.EventID
}

func (r *emptyWindowRepo) GetEvents(_ context.Context, after, until eventid.EventID, _ int, _ store.Filter) ([]*eventsourcing.Event[ulid.ULID], error) {
	if r.firstEnd.IsZero() {
		r.firstEnd = until
		time.Sleep(10 * time.Millisecond)
	} else if r.secondStart.IsZero() {
		r.secondStart = after
	}
	return nil, nil
}

func TestEmptyWindowAdvancesReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	repo := &emptyWindowRepo{}
	proj := testProjection{options: CatchUpOptions{CatchUpWindow: 5 * time.Millisecond}}
	err := resume(ctx, slog.Default(), nil, repo, "t", 1, &testConsumer{}, proj, resumeTokens{}, false, nil)
	require.NoError(t, err)
	require.NotEqual(t, eventid.Zero, repo.firstEnd)
	require.Equal(t, repo.firstEnd, repo.secondStart)
}
