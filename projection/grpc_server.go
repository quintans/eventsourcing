package projection

import (
	"context"
	"net"

	"github.com/quintans/eventsourcing"
	pb "github.com/quintans/eventsourcing/api/proto"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/faults"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The limits of a message of [GrpcServer.StreamEvents]. An event larger than that goes alone.
const (
	grpcMessageSize   = 1 << 20
	grpcMessageEvents = 500
)

// GrpcServer serves the events of a repository to a [GrpcRepository].
type GrpcServer[K eventsourcing.ID] struct {
	store EventsRepository[K]
}

// GetEvents returns the events in one response. It is what the clients of older releases call.
func (s *GrpcServer[K]) GetEvents(ctx context.Context, r *pb.GetEventsRequest) (*pb.GetEventsReply, error) {
	events, err := s.getEvents(ctx, r)
	if err != nil {
		return nil, err
	}
	pbEvents := make([]*pb.Event, len(events))
	for k, v := range events {
		pbEvents[k] = toPbEvent(v)
	}
	return &pb.GetEventsReply{Events: pbEvents}, nil
}

// StreamEvents returns the events of a single query in several messages, each with a limited size.
func (s *GrpcServer[K]) StreamEvents(r *pb.GetEventsRequest, stream pb.Store_StreamEventsServer) error {
	events, err := s.getEvents(stream.Context(), r)
	if err != nil {
		return err
	}

	reply, size := &pb.GetEventsReply{}, 0
	for _, v := range events {
		event := toPbEvent(v)
		eventSize := proto.Size(event)
		if len(reply.Events) > 0 && (size+eventSize > grpcMessageSize || len(reply.Events) == grpcMessageEvents) {
			if err := stream.Send(reply); err != nil {
				return faults.Wrap(err)
			}
			reply, size = &pb.GetEventsReply{}, 0
		}
		reply.Events = append(reply.Events, event)
		size += eventSize
	}
	if len(reply.Events) == 0 {
		return nil
	}
	return faults.Wrap(stream.Send(reply))
}

func (s *GrpcServer[K]) getEvents(ctx context.Context, r *pb.GetEventsRequest) ([]*eventsourcing.Event[K], error) {
	after, err := eventid.Parse(r.GetAfterEventId())
	if err != nil {
		return nil, faults.Wrap(err)
	}
	until, err := eventid.Parse(r.GetUntilEventId())
	if err != nil {
		return nil, faults.Wrap(err)
	}
	return s.store.GetEvents(ctx, after, until, int(r.GetLimit()), pbFilterToFilter(r.GetFilter()))
}

func toPbEvent[K eventsourcing.ID](v *eventsourcing.Event[K]) *pb.Event {
	return &pb.Event{
		Id:               v.ID.String(),
		AggregateId:      v.AggregateID.String(),
		AggregateVersion: v.AggregateVersion,
		AggregateKind:    v.AggregateKind.String(),
		Kind:             v.Kind.String(),
		Body:             v.Body,
		Discriminators:   v.Discriminator,
		Metadata:         v.Metadata,
		CreatedAt:        timestamppb.New(v.CreatedAt),
	}
}

func pbFilterToFilter(pbFilter *pb.Filter) store.Filter {
	if pbFilter == nil {
		return store.Filter{}
	}
	types := make([]eventsourcing.Kind, len(pbFilter.AggregateKinds))
	for k, v := range pbFilter.AggregateKinds {
		types[k] = eventsourcing.Kind(v)
	}
	filter := store.DiscriminatorFilter{}
	for _, kv := range pbFilter.Discriminators {
		filter = append(filter, &store.DiscriminatorKVs{
			Key:    kv.Key,
			Values: kv.Value,
		})
	}
	return store.Filter{
		AggregateKinds: types,
		Discriminator:  filter,
		Splits:         pbFilter.Splits,
		SplitIDs:       pbFilter.SplitIds,
	}
}

// StartGrpcServer serves the events of the repository until the context is done.
func StartGrpcServer[K eventsourcing.ID](ctx context.Context, address string, repo EventsRepository[K], options ...grpc.ServerOption) error {
	lis, err := net.Listen("tcp", address)
	if err != nil {
		return faults.Errorf("failed to listen: %w", err)
	}

	return ServeGrpc(ctx, lis, repo, options...)
}

// ServeGrpc serves the events of the repository on the listener until the context is done.
func ServeGrpc[K eventsourcing.ID](ctx context.Context, lis net.Listener, repo EventsRepository[K], options ...grpc.ServerOption) error {
	s := grpc.NewServer(options...)
	pb.RegisterStoreServer(s, &GrpcServer[K]{store: repo})

	stop := context.AfterFunc(ctx, s.GracefulStop)
	defer stop()

	if err := s.Serve(lis); err != nil {
		return faults.Errorf("failed to serve: %w", err)
	}
	return nil
}
