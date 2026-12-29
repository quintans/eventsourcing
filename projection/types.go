package projection

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/dist"
	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/faults"
)

// ResumeKey is used to retrieve the last event id to replay messages directly from the event store.
type ResumeKey struct {
	topic     string
	partition uint32
	// projection identifies a projection name for a topic.
	// The same topic can be consumed by different projections.
	projection string
}

func NewResumeKey(projectionName, topic string, partition uint32) (_ ResumeKey, er error) {
	defer faults.Catch(&er, "NewResumeKey(projectionName=%s, topic=%s, partition=%d)", projectionName, topic, partition)

	if projectionName == "" {
		return ResumeKey{}, faults.New("projection name cannot be empty")
	}
	if partition == 0 {
		return ResumeKey{}, faults.New("partition cannot be 0")
	}

	return ResumeKey{
		topic:      topic,
		partition:  partition,
		projection: projectionName,
	}, nil
}

func (r ResumeKey) Topic() string {
	return r.topic
}

func (r ResumeKey) Partition() uint32 {
	return r.partition
}

func (r ResumeKey) Projection() string {
	return r.projection
}

func (r ResumeKey) String() string {
	return fmt.Sprintf("%s:%s#%d", r.projection, r.topic, r.partition)
}

type ConsumerOptions[K eventsourcing.ID] struct {
	Filter  func(e *sink.Message[K]) bool
	AckWait time.Duration
	// StartPosition is where to start from, as returned by [Positioner]. It takes precedence over the start time.
	StartPosition string
	// Lost is called when the consumer stops because it missed messages. See [WithLostHandler].
	Lost func(error)
}

type ConsumerOption[K eventsourcing.ID] func(*ConsumerOptions[K])

func WithFilter[K eventsourcing.ID](filter func(e *sink.Message[K]) bool) ConsumerOption[K] {
	return func(o *ConsumerOptions[K]) {
		o.Filter = filter
	}
}

func WithAckWait[K eventsourcing.ID](ackWait time.Duration) ConsumerOption[K] {
	return func(o *ConsumerOptions[K]) {
		o.AckWait = ackWait
	}
}

// WithStartPosition starts the consumer from a position returned by [Positioner].
func WithStartPosition[K eventsourcing.ID](position string) ConsumerOption[K] {
	return func(o *ConsumerOptions[K]) {
		o.StartPosition = position
	}
}

// WithLostHandler sets the function called when a running consumer finds out that the message bus removed messages
// before they were consumed. It is called once, with [ErrMessagesLost], after the consumer has stopped by itself.
//
// Without it, or if the consumer does not support it, the messages that are left are consumed.
func WithLostHandler[K eventsourcing.ID](lost func(error)) ConsumerOption[K] {
	return func(o *ConsumerOptions[K]) {
		o.Lost = lost
	}
}

type Consumer[K eventsourcing.ID] interface {
	Topic() string
	// returns the subscriber Positions. The first Position should be 1
	StartConsumer(ctx context.Context, startTime *time.Time, projectionName string, handle ConsumerHandler[K], options ...ConsumerOption[K]) error
}

// Resumer is implemented by a [Consumer] that can tell if the message bus still has all the messages
// after the last position of a projection.
//
// If it does, a projection that finished its catchup continues from that position, however long ago the catchup was.
// Without it, only [CatchUpOptions.CatchUpWindow] is used to decide.
type Resumer interface {
	// CanResume reports whether StartConsumer, without a start time, continues from the last position of the projection
	// without missing messages. It must return false if it cannot be sure.
	CanResume(ctx context.Context, projectionName string) (bool, error)
}

// ErrPositionExpired is returned for a position that the message bus no longer has, or that is not of this consumer.
var ErrPositionExpired = errors.New("the message bus no longer has all the messages after the position")

// ErrMessagesLost is given to the lost handler of a consumer. See [WithLostHandler].
var ErrMessagesLost = errors.New("the message bus removed messages before they were consumed")

// Positioner is implemented by a [Consumer] that can start from a position of the message bus.
//
// The position is recorded before replaying the event store. An event is published after it is committed, so what the
// replay misses is after the position. Without it, the messages to consume after a replay are selected by time,
// and some can be missed if the clocks differ or if a transaction takes too long.
//
// StartConsumer must support [WithStartPosition], returning [ErrPositionExpired] like CheckPosition.
type Positioner interface {
	// Position returns the current end of the message bus or, if it comes first, the position that it had before the
	// overlap. The overlap is for the events that are published slightly before they can be read from the database.
	// The format is private to the consumer.
	Position(ctx context.Context, overlap time.Duration) (string, error)
	// CheckPosition returns ErrPositionExpired if the message bus no longer has all the messages after the position.
	CheckPosition(ctx context.Context, position string) error
}

// Tracker is implemented by a [Consumer] that can tell what a projection has already consumed.
//
// It is used to save the progress of a live projection. Without it, when the message bus loses messages that the
// projection needs, the catchup starts where the last one ended.
type Tracker interface {
	// End returns the current end of all the partitions of the topic, including the ones consumed by other instances.
	// The format is private to the consumer.
	End(ctx context.Context) (string, error)
	// Consumed reports whether the projection, in any of its instances, consumed all the messages before the end.
	// It must return false if it cannot be sure, as when messages may have been removed before being consumed.
	Consumed(ctx context.Context, projectionName, end string) (bool, error)
}

type ConsumerHandler[K eventsourcing.ID] func(ctx context.Context, e *sink.Message[K], partition uint32, seq uint64) error

type ConsumerTopic struct {
	Topic      string
	Partitions []uint32
}

type Event[K eventsourcing.ID] struct {
	ID               eventid.EventID
	AggregateID      K
	AggregateVersion uint32
	AggregateKind    eventsourcing.Kind
	Kind             eventsourcing.Kind
	Body             encoding.Base64
	Discriminator    eventsourcing.Discriminator
	CreatedAt        time.Time
}

func FromEvent[K eventsourcing.ID](e *eventsourcing.Event[K]) *Event[K] {
	return &Event[K]{
		ID:               e.ID,
		AggregateID:      e.AggregateID,
		AggregateVersion: e.AggregateVersion,
		AggregateKind:    e.AggregateKind,
		Kind:             e.Kind,
		Body:             e.Body,
		Discriminator:    e.Discriminator,
		CreatedAt:        e.CreatedAt,
	}
}

func FromMessage[K eventsourcing.ID](m *sink.Message[K]) *Event[K] {
	return &Event[K]{
		ID:               m.ID,
		AggregateID:      m.AggregateID,
		AggregateVersion: m.AggregateVersion,
		AggregateKind:    m.AggregateKind,
		Kind:             m.Kind,
		Body:             m.Body,
		Discriminator:    m.Discriminator,
		CreatedAt:        m.CreatedAt,
	}
}

type Token struct {
	Done    bool            `json:"done"`
	EventID eventid.EventID `json:"eventID"`
}

func ParseToken(s string) (_ Token, e error) {
	defer faults.Catch(&e, "projection.ParseToken(token=%s)", s)

	if s == "" {
		return Token{}, nil
	}

	t := Token{}
	err := json.Unmarshal([]byte(s), &t)
	if err != nil {
		return Token{}, faults.Errorf("parsing token data '%s': %w", s, err)
	}

	return t, nil
}

func (t Token) String() string {
	// don't want to return an error, so I use a poor man marshalling
	return fmt.Sprintf(`{"done": %t, "eventID": "%s"}`, t.Done, t.EventID)
}

func (t Token) IsEmpty() bool {
	return t.EventID.IsZero()
}

type Projection[K eventsourcing.ID] interface {
	Name() string
	CatchUpOptions() CatchUpOptions
	Handle(ctx context.Context, e Message[K]) error
}

type Message[K eventsourcing.ID] struct {
	Meta    Meta
	Message *sink.Message[K]
}

type MessageKind string

var (
	MessageKindCatchup MessageKind = "catchup"
	MessageKindLive    MessageKind = "live"
)

type Meta struct {
	Name      string
	Kind      MessageKind
	Partition uint32
	Sequence  uint64
}

type (
	LockerFactory     func(lockName string) dist.Locker
	WaitLockerFactory func(lockName string) dist.WaitLocker
	CatchUpCallback   func(context.Context, eventid.EventID) (eventid.EventID, error)
)

type CatchUpOptions struct {
	// StartOffset is how recent the events read in pages can be. The default is 1 minute.
	// The ones after it are read all at once, so that they are not out of order if one was committed late.
	// It is also how much of what was already in the message bus is consumed again after the replay.
	StartOffset time.Duration
	// CatchUpWindow is for how long the message bus is trusted to keep the messages. The default is 3 days.
	// It is not used if the consumer is a [Positioner] and a [Resumer], which ask the message bus instead.
	// A catchup that takes longer is followed by another one, before consuming the message bus.
	// If the consumer is not a [Resumer], a restart after this time since the last catchup does another one.
	CatchUpWindow        time.Duration
	UpdateResumeInterval time.Duration
	// RecoveryMargin is how long before the saved progress of a live projection a new catchup starts, when the message
	// bus no longer has all the messages that the projection needs. The default is 1 minute.
	// It has to be longer than an event takes to reach the message bus, plus the difference between the clocks.
	// The progress is only saved if the consumer is a [Tracker].
	RecoveryMargin time.Duration

	AggregateKinds []eventsourcing.Kind
	// Discriminator filters on top of discriminator. Every key of the map is ANDed with every OR of the values
	// eg: [{"geo": "EU"}, {"geo": "USA"}, {"membership": "prime"}] equals to:  geo IN ("EU", "USA") AND membership = "prime"
	Discriminator store.DiscriminatorFilter
	BatchSize     int
}
