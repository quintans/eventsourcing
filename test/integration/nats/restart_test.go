//go:build integration

package nats

import (
	"context"
	"testing"

	natsgo "github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/projection"
	pnats "github.com/quintans/eventsourcing/projection/nats"
	"github.com/quintans/eventsourcing/sink/nats"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/integration"
	"github.com/quintans/eventsourcing/util/ids"
)

func TestNATSRestartLongAfterCatchup(t *testing.T) {
	t.Parallel()

	topic := test.RandStr("accounts")
	// partition 2 is idle, since there is only one aggregate
	sinker, err := nats.NewSink[ids.AggID](&integration.MockKVStore{}, logger, topic, 2, natsUri)
	require.NoError(t, err)
	defer sinker.Close()

	nc, err := natsgo.Connect(natsUri)
	require.NoError(t, err)
	defer nc.Close()
	js, err := nc.JetStream()
	require.NoError(t, err)

	integration.RestartLongAfterCatchup(t, logger, topic, sinker,
		func(ctx context.Context) projection.Consumer[ids.AggID] {
			sub, err := pnats.NewSubscriberWithURL[ids.AggID](ctx, logger, natsUri, projection.ConsumerTopic{Topic: topic, Partitions: []uint32{1, 2}})
			require.NoError(t, err)
			return sub
		},
		func() {
			for part := uint32(1); part <= 2; part++ {
				stream, err := nats.ComposeTopic(topic, part)
				require.NoError(t, err)
				require.NoError(t, js.PurgeStream(stream))
			}
		},
	)
}
