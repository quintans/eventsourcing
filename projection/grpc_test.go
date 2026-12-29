package projection

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	pb "github.com/quintans/eventsourcing/api/proto"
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
			Metadata:         eventsourcing.Metadata{"actor": "u-1"},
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

type slowEventsRepository struct{}

func (slowEventsRepository) GetEvents(ctx context.Context, _, _ eventid.EventID, _ int, _ store.Filter) ([]*eventsourcing.Event[ids.AggID], error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestGrpcRepositoryTimesOut(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = ServeGrpc[ids.AggID](t.Context(), lis, slowEventsRepository{}) }()

	client, err := NewGrpcRepository[ids.AggID](lis.Addr().String(), WithGrpcTimeout(50*time.Millisecond))
	require.NoError(t, err)
	defer client.Close()

	start := time.Now()
	_, err = client.GetEvents(t.Context(), eventid.Zero, eventid.New(), 10, store.Filter{})
	require.Error(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
}

func TestGrpcServerRejectsInvalidEventIDs(t *testing.T) {
	server := &GrpcServer[ids.AggID]{store: &fakeEventsRepository{}}

	_, err := server.GetEvents(t.Context(), &pb.GetEventsRequest{AfterEventId: "bad"})
	require.Error(t, err)
	_, err = server.GetEvents(t.Context(), &pb.GetEventsRequest{UntilEventId: "bad"})
	require.Error(t, err)
}

// The last part of a replay has no limit, so it can be larger than the default limit of gRPC.
func TestGrpcRepositoryReceivesLargeResponses(t *testing.T) {
	repo := &fakeEventsRepository{}
	for range 6 {
		repo.events = append(repo.events, &eventsourcing.Event[ids.AggID]{
			ID: eventid.New(), AggregateID: ids.New(), Kind: "MoneyDeposited", Body: make([]byte, 1<<20),
		})
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = ServeGrpc(t.Context(), lis, repo) }()

	client, err := NewGrpcRepository[ids.AggID](lis.Addr().String())
	require.NoError(t, err)
	defer client.Close()

	events, err := client.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, store.Filter{})
	require.NoError(t, err)
	require.Len(t, events, len(repo.events))
}
