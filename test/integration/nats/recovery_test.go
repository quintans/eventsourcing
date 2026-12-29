//go:build integration

package nats

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/sink/nats"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/integration"
	"github.com/quintans/eventsourcing/util/ids"
)

func TestNATSRecoversLostMessages(t *testing.T) {
	t.Parallel()

	topic := test.RandStr("lost")
	sinker, err := nats.NewSink[ids.AggID](&integration.MockKVStore{}, logger, topic, 2, natsUri)
	require.NoError(t, err)
	defer sinker.Close()
	js := jetStream(t)

	integration.RecoverLostMessages(t, logger, topic, sinker,
		func(ctx context.Context) projection.Consumer[ids.AggID] { return newSubscriber(t, ctx, topic, 1, 2) },
		func() {
			for _, part := range []uint32{1, 2} {
				stream, err := nats.ComposeTopic(topic, part)
				require.NoError(t, err)
				require.NoError(t, js.PurgeStream(stream))
			}
		},
	)
}

func TestNATSInstancesDoNotLoseMessages(t *testing.T) {
	t.Parallel()

	topic := test.RandStr("shared")
	sinker, err := nats.NewSink[ids.AggID](&integration.MockKVStore{}, logger, topic, 1, natsUri)
	require.NoError(t, err)
	defer sinker.Close()

	integration.ShareWithoutRecovering(t, logger, topic, sinker, func(ctx context.Context) projection.Consumer[ids.AggID] {
		return newSubscriber(t, ctx, topic, 1)
	})
}
