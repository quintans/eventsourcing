package projection

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
	require.Error(t, server.StreamEvents(&pb.GetEventsRequest{AfterEventId: "bad"}, recordingStream{&grpcContextStream{ctx: t.Context()}, nil}))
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

type grpcContextStream struct {
	pb.Store_StreamEventsServer
	ctx context.Context
}

func (s *grpcContextStream) Context() context.Context { return s.ctx }

// serveGrpc starts a server and returns a client for it, connected with the given options.
func serveGrpc(t *testing.T, server pb.StoreServer, options ...GrpcOption) *GrpcRepository[ids.AggID, *ids.AggID] {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	pb.RegisterStoreServer(s, server)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)

	client, err := NewGrpcRepository[ids.AggID](lis.Addr().String(), options...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func fakeEvents(n, size int) []*eventsourcing.Event[ids.AggID] {
	var events []*eventsourcing.Event[ids.AggID]
	for range n {
		events = append(events, &eventsourcing.Event[ids.AggID]{
			ID: eventid.New(), AggregateID: ids.New(), Kind: "MoneyDeposited", Body: make([]byte, size), CreatedAt: time.Now().UTC(),
		})
	}
	return events
}

// recordingServer calls onSend with every message before it is sent.
type recordingServer struct {
	pb.StoreServer
	onSend func(*pb.GetEventsReply) error
}

type recordingStream struct {
	pb.Store_StreamEventsServer
	onSend func(*pb.GetEventsReply) error
}

func (s recordingServer) StreamEvents(r *pb.GetEventsRequest, stream pb.Store_StreamEventsServer) error {
	return s.StoreServer.StreamEvents(r, recordingStream{stream, s.onSend})
}

func (s recordingStream) Send(r *pb.GetEventsReply) error {
	if err := s.onSend(r); err != nil {
		return err
	}
	return s.Store_StreamEventsServer.Send(r)
}

// The size of a message does not depend on how many events there are.
func TestGrpcEventsAreSentInSeveralMessages(t *testing.T) {
	for name, tt := range map[string]struct {
		events   []*eventsourcing.Event[ids.AggID]
		messages []int
	}{
		"none":         {nil, nil},
		"by count":     {fakeEvents(2*grpcMessageEvents+1, 1), []int{grpcMessageEvents, grpcMessageEvents, 1}},
		"full":         {fakeEvents(grpcMessageEvents, 1), []int{grpcMessageEvents}},
		"by size":      {fakeEvents(5, grpcMessageSize*2/5), []int{2, 2, 1}},
		"large events": {fakeEvents(2, grpcMessageSize*2), []int{1, 1}},
	} {
		t.Run(name, func(t *testing.T) {
			var messages []int
			client := serveGrpc(t, recordingServer{
				&GrpcServer[ids.AggID]{store: &fakeEventsRepository{events: tt.events}},
				func(r *pb.GetEventsReply) error { messages = append(messages, len(r.Events)); return nil },
			})
			events, err := client.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, store.Filter{})
			require.NoError(t, err)
			require.Equal(t, tt.messages, messages)
			require.Len(t, events, len(tt.events))
			for i, e := range events {
				require.Equal(t, tt.events[i].ID, e.ID)
			}
		})
	}
}

// The timeout is for each message, not for all of them.
func TestGrpcTimeoutStartsAgainWithEachMessage(t *testing.T) {
	const timeout = 400 * time.Millisecond
	sent := 0
	var stall time.Duration
	client := serveGrpc(t, recordingServer{
		&GrpcServer[ids.AggID]{store: &fakeEventsRepository{events: fakeEvents(5, grpcMessageSize)}},
		func(*pb.GetEventsReply) error {
			sent++
			time.Sleep(timeout / 4)
			if sent == 3 {
				time.Sleep(stall)
			}
			return nil
		},
	}, WithGrpcTimeout(timeout))

	start := time.Now()
	events, err := client.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, store.Filter{})
	require.NoError(t, err)
	require.Len(t, events, 5)
	require.Greater(t, time.Since(start), timeout)

	sent, stall = 0, 3*timeout
	_, err = client.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, store.Filter{})
	require.Equal(t, codes.DeadlineExceeded, status.Code(errors.Unwrap(err)), "%v", err)
}

// If the server fails after some events, the client does not take them for all the events.
func TestGrpcFailureInTheMiddleOfTheEvents(t *testing.T) {
	sent := 0
	client := serveGrpc(t, recordingServer{
		&GrpcServer[ids.AggID]{store: &fakeEventsRepository{events: fakeEvents(3, grpcMessageSize)}},
		func(*pb.GetEventsReply) error {
			sent++
			if sent == 3 {
				return errors.New("failed")
			}
			return nil
		},
	})
	events, err := client.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, store.Filter{})
	require.ErrorContains(t, err, "failed")
	require.Nil(t, events)
}

func TestGrpcCancelledByTheCaller(t *testing.T) {
	client := serveGrpc(t, &GrpcServer[ids.AggID]{store: slowEventsRepository{}})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := client.GetEvents(ctx, eventid.Zero, eventid.Max, 0, store.Filter{})
	require.Error(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
}

// oldServer only has the call of the older releases.
type oldServer struct {
	pb.UnimplementedStoreServer
	server *GrpcServer[ids.AggID]
}

func (s *oldServer) GetEvents(ctx context.Context, r *pb.GetEventsRequest) (*pb.GetEventsReply, error) {
	return s.server.GetEvents(ctx, r)
}

func TestGrpcServerOfAnOlderRelease(t *testing.T) {
	want := fakeEvents(6, 1<<20)
	client := serveGrpc(t, &oldServer{server: &GrpcServer[ids.AggID]{store: &fakeEventsRepository{events: want}}})
	events, err := client.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, store.Filter{})
	require.NoError(t, err)
	require.Equal(t, want, events)
}

// The clients of older releases still have their call.
func TestGrpcClientOfAnOlderRelease(t *testing.T) {
	want := fakeEvents(3, 10)
	client := serveGrpc(t, &GrpcServer[ids.AggID]{store: &fakeEventsRepository{events: want}})
	reply, err := client.client.GetEvents(t.Context(), &pb.GetEventsRequest{AfterEventId: eventid.Zero.String(), UntilEventId: eventid.Max.String()})
	require.NoError(t, err)
	require.Len(t, reply.Events, 3)
}
