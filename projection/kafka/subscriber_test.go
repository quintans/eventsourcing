package kafka

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"
)

type fakeGroup struct {
	sarama.ConsumerGroup
	consume func(context.Context, sarama.ConsumerGroupHandler) error
	closed  chan struct{}
}

func (g *fakeGroup) Consume(ctx context.Context, _ []string, h sarama.ConsumerGroupHandler) error {
	return g.consume(ctx, h)
}
func (g *fakeGroup) Close() error { close(g.closed); return nil }

func TestConsumerStartup(t *testing.T) {
	failure := errors.New("setup failed")
	for _, tc := range []struct {
		name    string
		consume func(context.Context, sarama.ConsumerGroupHandler) error
		want    error
	}{
		{"failure", func(context.Context, sarama.ConsumerGroupHandler) error { return failure }, failure},
		{"rebalance", func(ctx context.Context, h sarama.ConsumerGroupHandler) error {
			if err := h.Setup(nil); err != nil {
				return err
			}
			if err := h.Setup(nil); err != nil {
				return err
			}
			<-ctx.Done()
			return nil
		}, nil},
		{"canceled", nil, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if tc.consume == nil {
				cancel()
			}
			group := &fakeGroup{consume: tc.consume, closed: make(chan struct{})}
			consumer := Consumer[ulid.ULID]{logger: slog.Default(), ready: make(chan error, 1)}
			require.ErrorIs(t, consumer.start(ctx, group), tc.want)
			cancel()
			select {
			case <-group.closed:
			case <-time.After(time.Second):
				t.Fatal("group was not closed")
			}
		})
	}
}

type fakeClient struct {
	sarama.Client
	errs  []error
	calls int
}

func (*fakeClient) RefreshMetadata(...string) error    { return nil }
func (*fakeClient) Partitions(string) ([]int32, error) { return []int32{0}, nil }

// GetOffset returns the errors, one per call, and then the offset 7
func (c *fakeClient) GetOffset(string, int32, int64) (int64, error) {
	c.calls++
	if c.calls <= len(c.errs) {
		return -1, c.errs[c.calls-1]
	}
	return 7, nil
}

func TestPositionsWaitsForLeader(t *testing.T) {
	client := &fakeClient{errs: []error{
		sarama.ErrUnknownTopicOrPartition,
		sarama.ErrLeaderNotAvailable,
		sarama.ErrNotLeaderForPartition,
	}}
	sub := &Subscriber[ulid.ULID]{client: client, topic: "accounts"}

	pos, err := sub.positions(t.Context(), time.Now())
	require.NoError(t, err)
	require.Equal(t, map[int32]int64{0: 7}, pos)
	require.Equal(t, 5, client.calls)
}

func TestPositionsFailsOnOtherErrors(t *testing.T) {
	client := &fakeClient{errs: []error{sarama.ErrTopicAuthorizationFailed}}
	sub := &Subscriber[ulid.ULID]{client: client, topic: "accounts"}

	_, err := sub.positions(t.Context(), time.Now())
	require.ErrorIs(t, err, sarama.ErrTopicAuthorizationFailed)
	require.Equal(t, 1, client.calls)
}

func TestPositionsStopsWaitingWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	client := &fakeClient{errs: []error{sarama.ErrLeaderNotAvailable, sarama.ErrLeaderNotAvailable}}
	sub := &Subscriber[ulid.ULID]{client: client, topic: "accounts"}

	_, err := sub.positions(ctx, time.Now())
	require.Error(t, err)
	require.Less(t, client.calls, 3)
}

// Once it has started, an error of the group does not stop the consumer for good.
func TestConsumerKeepsTryingAfterStarting(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	again := make(chan struct{})
	calls := 0
	group := &fakeGroup{closed: make(chan struct{}), consume: func(ctx context.Context, h sarama.ConsumerGroupHandler) error {
		calls++
		if calls == 1 {
			return h.Setup(nil)
		}
		if calls <= 3 {
			return errors.New("broker is down")
		}
		close(again)
		<-ctx.Done()
		return nil
	}}
	consumer := Consumer[ulid.ULID]{logger: slog.Default(), ready: make(chan error, 1)}
	require.NoError(t, consumer.start(ctx, group))
	select {
	case <-again:
	case <-ctx.Done():
		t.Fatal("it gave up")
	}
}
