package sink_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/util/ids"
)

func TestJSONCodecRoundTrip(t *testing.T) {
	codec := sink.JSONCodec[ids.AggID, *ids.AggID]{}
	event := &eventsourcing.Event[ids.AggID]{
		ID:               eventid.New(),
		AggregateID:      ids.New(),
		AggregateIDHash:  123,
		AggregateVersion: 4,
		AggregateKind:    "Account",
		Kind:             "MoneyDeposited",
		Body:             []byte(`{"money":10}`),
		Discriminator:    eventsourcing.Discriminator{"tenant": "acme"},
		Metadata:         eventsourcing.Metadata{"actor": "u-1"},
		CreatedAt:        time.Now().UTC().Truncate(time.Millisecond),
		Migrated:         true,
	}

	data, err := codec.Encode(event)
	require.NoError(t, err)

	msg, err := codec.Decode(data)
	require.NoError(t, err)
	// a message is the event without what only matters to the event store
	require.Equal(t, sink.ToMessage(event), msg)
	require.Contains(t, msg.String(), event.ID.String())
	require.Contains(t, msg.String(), event.AggregateID.String())
	require.Contains(t, msg.String(), "u-1")

	// optional, and unknown to the older releases
	event.Metadata = nil
	data, err = codec.Encode(event)
	require.NoError(t, err)
	require.NotContains(t, string(data), "metadata")
	msg, err = codec.Decode(data)
	require.NoError(t, err)
	require.Nil(t, msg.Metadata)
}

func TestJSONCodecRejectsInvalidMessages(t *testing.T) {
	codec := sink.JSONCodec[ids.AggID, *ids.AggID]{}

	_, err := codec.Decode([]byte("not json"))
	require.Error(t, err)

	_, err = codec.Decode([]byte(`{"id":"` + eventid.New().String() + `","aggregate_id":"not-an-id"}`))
	require.ErrorContains(t, err, "not-an-id")

	_, err = codec.Decode([]byte(`{"id":"not-an-event-id","aggregate_id":"` + ids.New().String() + `"}`))
	require.Error(t, err)
}
