package projection

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util/ids"
)

type fakeEventsRepository struct {
	filter store.Filter
	events []*eventsourcing.Event[ids.AggID]
}

func (f *fakeEventsRepository) GetEvents(_ context.Context, _, _ eventid.EventID, _ int, filter store.Filter) ([]*eventsourcing.Event[ids.AggID], error) {
	f.filter = filter
	return f.events, nil
}

func TestGrpcRepositoryRoundTrip(t *testing.T) {
	createdAt := time.Now().UTC().Truncate(time.Millisecond)
	repo := &fakeEventsRepository{
		events: []*eventsourcing.Event[ids.AggID]{{
			ID:               eventid.New(),
			AggregateID:      ids.New(),
			AggregateVersion: 3,
			AggregateKind:    "Account",
			Kind:             "MoneyDeposited",
			Body:             []byte(`{"money":10}`),
			Discriminator:    eventsourcing.Discriminator{"tenant": "acme"},
			CreatedAt:        createdAt,
		}},
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan error, 1)
	go func() { served <- ServeGrpc(t.Context(), lis, repo) }()

	client, err := NewGrpcRepository[ids.AggID](lis.Addr().String())
	require.NoError(t, err)

	filter := store.Filter{AggregateKinds: []eventsourcing.Kind{"Account"}, Splits: 2, SplitIDs: []uint32{2}}
	filter.Discriminator.Add("tenant", "acme")

	// the connection is reused by the calls
	for range 2 {
		events, err := client.GetEvents(t.Context(), eventid.Zero, eventid.New(), 10, filter)
		require.NoError(t, err)
		require.Equal(t, repo.events, events)
	}
	require.Equal(t, filter, repo.filter)

	require.NoError(t, client.Close())
}
