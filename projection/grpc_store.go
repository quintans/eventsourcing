package projection

import (
	"context"
	"math"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/quintans/faults"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/quintans/eventsourcing"
	pb "github.com/quintans/eventsourcing/api/proto"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
)

const defaultGrpcTimeout = 10 * time.Second

type grpcOptions struct {
	timeout     time.Duration
	dialOptions []grpc.DialOption
}

type GrpcOption func(*grpcOptions)

// WithGrpcTimeout sets the time limit of a call. The default is 10s.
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
			// the last part of a replay is not split in pages. The default is 4 MB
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
	pbFilter := filterToPbFilter(filter)

	if c.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}
	r, err := c.client.GetEvents(ctx, &pb.GetEventsRequest{
		AfterEventId: after.String(),
		UntilEventId: until.String(),
		Limit:        int32(limit),
		Filter:       pbFilter,
	})
	if err != nil {
		return nil, faults.Errorf("could not get events: %w", err)
	}

	events := make([]*eventsourcing.Event[K], len(r.Events))
	for k, v := range r.Events {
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

		events[k] = &eventsourcing.Event[K]{
			ID:               eID,
			AggregateID:      *idPtr,
			AggregateVersion: v.AggregateVersion,
			AggregateKind:    eventsourcing.Kind(v.AggregateKind),
			Kind:             eventsourcing.Kind(v.Kind),
			Body:             v.Body,
			Discriminator:    v.Discriminators,
			Metadata:         v.Metadata,
			CreatedAt:        v.CreatedAt.AsTime(),
		}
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
