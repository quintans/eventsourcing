package projection

import (
	"context"
	"errors"
	"io"
	"math"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/quintans/faults"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/quintans/eventsourcing"
	pb "github.com/quintans/eventsourcing/api/proto"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
)

const defaultGrpcTimeout = 10 * time.Second

var errGrpcTimeout = errors.New("no answer from the server")

type grpcOptions struct {
	timeout     time.Duration
	dialOptions []grpc.DialOption
}

type GrpcOption func(*grpcOptions)

// WithGrpcTimeout sets how long to wait for the server. The default is 10s.
//
// The events come in several messages and the time starts again after each one, so it does not limit the size
// of the response. The wait for the first one includes the query. With a server of an older release,
// which returns everything in one message, it is the time limit of the call.
func WithGrpcTimeout(timeout time.Duration) GrpcOption {
	return func(o *grpcOptions) {
		o.timeout = timeout
	}
}

// WithGrpcDialOptions adds dial options, like transport credentials. Without them the connection is not encrypted.
func WithGrpcDialOptions(options ...grpc.DialOption) GrpcOption {
	return func(o *grpcOptions) {
		o.dialOptions = append(o.dialOptions, options...)
	}
}

// GrpcRepository retrieves events from a remote event store, served by [StartGrpcServer].
type GrpcRepository[K eventsourcing.ID, PK eventsourcing.IDPt[K]] struct {
	conn    *grpc.ClientConn
	client  pb.StoreClient
	timeout time.Duration
}

var _ EventsRepository[ulid.ULID] = (*GrpcRepository[ulid.ULID, *ulid.ULID])(nil)

// NewGrpcRepository creates a repository with a connection that is shared by all the calls.
// The connection is established on the first call. Close should be called when the repository is no longer needed.
func NewGrpcRepository[K eventsourcing.ID, PK eventsourcing.IDPt[K]](address string, options ...GrpcOption) (*GrpcRepository[K, PK], error) {
	opts := grpcOptions{
		timeout: defaultGrpcTimeout,
		// can be overridden by the dial options
		dialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			// for a large event, and for the servers of older releases, that return all the events in one message.
			// The default is 4 MB
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(math.MaxInt32)),
		},
	}
	for _, o := range options {
		o(&opts)
	}

	conn, err := grpc.NewClient(address, opts.dialOptions...)
	if err != nil {
		return nil, faults.Errorf("creating grpc client for '%s': %w", address, err)
	}

	return &GrpcRepository[K, PK]{
		conn:    conn,
		client:  pb.NewStoreClient(conn),
		timeout: opts.timeout,
	}, nil
}

// Close closes the connection.
func (c *GrpcRepository[K, PK]) Close() error {
	return faults.Wrap(c.conn.Close())
}

func (c *GrpcRepository[K, PK]) GetEvents(ctx context.Context, after, until eventid.EventID, limit int, filter store.Filter) ([]*eventsourcing.Event[K], error) {
	req := &pb.GetEventsRequest{
		AfterEventId: after.String(),
		UntilEventId: until.String(),
		Limit:        int32(limit),
		Filter:       filterToPbFilter(filter),
	}
	events, err := c.streamEvents(ctx, req)
	if status.Code(err) == codes.Unimplemented {
		// the server is of an older release
		events, err = c.getEvents(ctx, req)
	}
	if err != nil {
		return nil, faults.Errorf("could not get events: %w", err)
	}
	return events, nil
}

func (c *GrpcRepository[K, PK]) streamEvents(ctx context.Context, req *pb.GetEventsRequest) ([]*eventsourcing.Event[K], error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	// the first wait includes the connection
	var timer *time.Timer
	if c.timeout > 0 {
		timer = time.AfterFunc(c.timeout, func() { cancel(errGrpcTimeout) })
		defer timer.Stop()
	}

	events := []*eventsourcing.Event[K]{}
	timedOut := func(err error) error {
		if errors.Is(context.Cause(ctx), errGrpcTimeout) {
			return status.Errorf(codes.DeadlineExceeded, "no answer from the server in %s, after %d events", c.timeout, len(events))
		}
		return err
	}
	stream, err := c.client.StreamEvents(ctx, req)
	if err != nil {
		return nil, timedOut(err)
	}
	for {
		reply, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return events, nil
		}
		if err != nil {
			return nil, timedOut(err)
		}
		if timer != nil {
			timer.Reset(c.timeout)
		}
		events, err = appendPbEvents[K, PK](events, reply.Events)
		if err != nil {
			return nil, err
		}
	}
}

func (c *GrpcRepository[K, PK]) getEvents(ctx context.Context, req *pb.GetEventsRequest) ([]*eventsourcing.Event[K], error) {
	if c.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}
	reply, err := c.client.GetEvents(ctx, req)
	if err != nil {
		return nil, err
	}
	return appendPbEvents[K, PK]([]*eventsourcing.Event[K]{}, reply.Events)
}

func appendPbEvents[K eventsourcing.ID, PK eventsourcing.IDPt[K]](events []*eventsourcing.Event[K], pbEvents []*pb.Event) ([]*eventsourcing.Event[K], error) {
	for _, v := range pbEvents {
		if err := v.CreatedAt.CheckValid(); err != nil {
			return nil, faults.Errorf("invalid event timestamp: %w", err)
		}
		eID, err := eventid.Parse(v.Id)
		if err != nil {
			return nil, faults.Errorf("unable to parse message ID '%s': %w", v.Id, err)
		}

		idPtr := PK(new(K))
		err = idPtr.UnmarshalText([]byte(v.AggregateId))
		if err != nil {
			return nil, faults.Errorf("unmarshaling id '%s': %w", v.AggregateId, err)
		}

		events = append(events, &eventsourcing.Event[K]{
			ID:               eID,
			AggregateID:      *idPtr,
			AggregateVersion: v.AggregateVersion,
			AggregateKind:    eventsourcing.Kind(v.AggregateKind),
			Kind:             eventsourcing.Kind(v.Kind),
			Body:             v.Body,
			Discriminator:    v.Discriminators,
			Metadata:         v.Metadata,
			CreatedAt:        v.CreatedAt.AsTime(),
		})
	}
	return events, nil
}

func filterToPbFilter(filter store.Filter) *pb.Filter {
	types := make([]string, len(filter.AggregateKinds))
	for k, v := range filter.AggregateKinds {
		types[k] = v.String()
	}
	discriminator := []*pb.Discriminator{}
	for _, v := range filter.Discriminator {
		discriminator = append(discriminator, &pb.Discriminator{Key: v.Key, Value: v.Values})
	}
	return &pb.Filter{
		AggregateKinds: types,
		Discriminators: discriminator,
		Splits:         filter.Splits,
		SplitIds:       filter.SplitIDs,
	}
}
