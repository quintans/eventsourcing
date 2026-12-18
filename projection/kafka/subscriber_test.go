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
