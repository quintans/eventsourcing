package kafka

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/cenkalti/backoff"
	"github.com/oklog/ulid/v2"
	"github.com/teris-io/shortid"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing/log"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/sink"
)

// NewSubscriberWithBrokers creates a subscriber with its own client, that is closed when the context is done.
//
// Without a valid offset, a partition is consumed from its oldest message, whatever the configuration has in
// Consumer.Offsets.Initial. It happens when a partition is added to the topic, or when the offset has expired.
// Starting from the newest one would silently skip messages.
func NewSubscriberWithBrokers[K eventsourcing.ID, PK eventsourcing.IDPt[K]](
	ctx context.Context,
	logger *slog.Logger,
	brokers []string,
	topic string,
	config *sarama.Config,
) (*Subscriber[K], error) {
	if config == nil {
		config = sarama.NewConfig()
	}
	config.Consumer.Return.Errors = true
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	client, err := sarama.NewClient(brokers, config)
	if err != nil {
		return nil, faults.Errorf("instantiating Kafka client: %w", err)
	}
	subscriber, err := NewSubscriberWithClient[K, PK](
		logger,
		client,
		topic,
	)
	if err != nil {
		_ = client.Close()
		return nil, faults.Wrap(err)
	}
	go func() {
		<-ctx.Done()
		subscriber.Shutdown()
		client.Close()
	}()

	return subscriber, nil
}

type SubOption[K eventsourcing.ID] func(*Subscriber[K])

func WithMsgCodec[K eventsourcing.ID](codec sink.Codec[K]) SubOption[K] {
	return func(r *Subscriber[K]) {
		r.codec = codec
	}
}

var (
	_ projection.Consumer[*ulid.ULID] = (*Subscriber[*ulid.ULID])(nil)
	_ projection.Resumer              = (*Subscriber[*ulid.ULID])(nil)
	_ projection.Positioner           = (*Subscriber[*ulid.ULID])(nil)
	_ projection.Tracker              = (*Subscriber[*ulid.ULID])(nil)
)

type Subscriber[K eventsourcing.ID] struct {
	logger *slog.Logger
	client sarama.Client
	topic  string
	codec  sink.Codec[K]

	mu            sync.Mutex
	shutdownHooks []func()
}

// NewSubscriberWithClient creates a subscriber with a client that belongs to the caller.
//
// Set Consumer.Offsets.Initial to sarama.OffsetOldest in the configuration of the client. The default is the newest
// message, which skips the ones of a partition that was added to the topic or whose offset has expired.
func NewSubscriberWithClient[K eventsourcing.ID, PK eventsourcing.IDPt[K]](
	logger *slog.Logger,
	client sarama.Client,
	topic string,
	options ...SubOption[K],
) (*Subscriber[K], error) {
	if topic == "" {
		return nil, faults.New("empty topic provided")
	}

	if client.Config().Consumer.Offsets.Initial != sarama.OffsetOldest {
		logger.Warn("Messages can be skipped. Set Consumer.Offsets.Initial to OffsetOldest in the Kafka client", "topic", topic)
	}

	if _, err := client.Partitions(topic); err != nil {
		return nil, faults.Errorf("getting partitions: %w", err)
	}
	s := &Subscriber[K]{
		logger: logger.With(
			"subscriber", "kafka",
			"id", "subscriber-"+shortid.MustGenerate(),
		),
		client: client,
		topic:  topic,
		codec:  sink.JSONCodec[K, PK]{},
	}

	for _, o := range options {
		o(s)
	}

	return s, nil
}

func (s *Subscriber[K]) Shutdown() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, fn := range s.shutdownHooks {
		fn()
	}
	s.shutdownHooks = nil
}

func (s *Subscriber[K]) AddShutdownHook(hook func()) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.shutdownHooks = append(s.shutdownHooks, hook)
}

func (s *Subscriber[K]) Topic() (topic string) {
	return s.topic
}

// partitions returns the current partitions of the topic, since they can be added at any time.
func (s *Subscriber[K]) partitions() ([]int32, error) {
	if err := s.client.RefreshMetadata(s.topic); err != nil {
		return nil, faults.Errorf("refreshing topic '%s': %w", s.topic, err)
	}
	partitions, err := s.client.Partitions(s.topic)
	return partitions, faults.Wrapf(err, "getting partitions of topic '%s'", s.topic)
}

// getOffset gets an offset of a partition, waiting for the partition to have a leader.
// Sarama only retries once, without waiting, which is not enough when the topic was just created or a leader is being elected.
func (s *Subscriber[K]) getOffset(ctx context.Context, partition int32, at int64) (int64, error) {
	bo := backoff.NewExponentialBackOff()
	bo.InitialInterval = 100 * time.Millisecond
	bo.MaxInterval = time.Second
	bo.MaxElapsedTime = 10 * time.Second

	var offset int64
	err := backoff.Retry(func() error {
		var err error
		offset, err = s.client.GetOffset(s.topic, partition, at)
		if err != nil && !isLeaderError(err) {
			return backoff.Permanent(err)
		}
		return err
	}, backoff.WithContext(bo, ctx))
	if err != nil {
		return 0, faults.Wrap(err)
	}

	return offset, nil
}

// isLeaderError reports whether the error goes away once the partition has a leader and the brokers know about it.
func isLeaderError(err error) bool {
	return errors.Is(err, sarama.ErrNotLeaderForPartition) ||
		errors.Is(err, sarama.ErrLeaderNotAvailable) ||
		errors.Is(err, sarama.ErrUnknownTopicOrPartition)
}

func (s *Subscriber[K]) positions(ctx context.Context, startTime time.Time) (map[int32]int64, error) {
	partitions, err := s.partitions()
	if err != nil {
		return nil, err
	}
	bms := map[int32]int64{}
	for _, p := range partitions {
		// read first, so that a message arriving in between is not skipped
		end, err := s.getOffset(ctx, p, sarama.OffsetNewest)
		if err != nil {
			return nil, faults.Wrap(err)
		}
		seq, err := s.getOffset(ctx, p, startTime.UnixMilli())
		if err != nil {
			return nil, faults.Wrap(err)
		}
		if seq < 0 || seq > end {
			// There are no messages since the start time. Without a valid offset nothing would be committed,
			// and the messages arriving while the projection is stopped would be missed.
			seq = end
		}
		bms[p] = seq
	}

	return bms, nil
}

// Position returns, as JSON, the offset of the next message of each partition. See [projection.Positioner].
func (s *Subscriber[K]) Position(ctx context.Context, overlap time.Duration) (string, error) {
	// it already is the end if there are no messages since then
	offsets, err := s.positions(ctx, time.Now().Add(-overlap))
	if err != nil {
		return "", faults.Errorf("getting the position of topic '%s': %w", s.topic, err)
	}
	b, err := json.Marshal(offsets, json.Deterministic(true))
	return string(b), faults.Wrap(err)
}

// CheckPosition reports whether the topic still has all the messages after the position. See [projection.Positioner].
func (s *Subscriber[K]) CheckPosition(ctx context.Context, position string) error {
	_, err := s.parsePosition(ctx, position)
	return err
}

// parsePosition returns the offset of every partition, or ErrPositionExpired if the topic no longer has them.
func (s *Subscriber[K]) parsePosition(ctx context.Context, position string) (map[int32]int64, error) {
	offsets := map[int32]int64{}
	if err := json.Unmarshal([]byte(position), &offsets); err != nil {
		return nil, faults.Errorf("position '%s' is not of Kafka: %w: %w", position, projection.ErrPositionExpired, err)
	}
	partitions, err := s.partitions()
	if err != nil {
		return nil, err
	}
	for p := range offsets {
		if !slices.Contains(partitions, p) {
			return nil, faults.Errorf("topic '%s' has no partition %d: %w", s.topic, p, projection.ErrPositionExpired)
		}
	}
	for _, p := range partitions {
		oldest, err := s.getOffset(ctx, p, sarama.OffsetOldest)
		if err != nil {
			return nil, faults.Errorf("getting oldest offset of partition %d: %w", p, err)
		}
		newest, err := s.getOffset(ctx, p, sarama.OffsetNewest)
		if err != nil {
			return nil, faults.Errorf("getting newest offset of partition %d: %w", p, err)
		}
		offset, ok := offsets[p]
		if !ok {
			// Added to the topic after the position was recorded, so all of its messages are needed
			if oldest > 0 {
				return nil, faults.Errorf("topic '%s' partition %d, added later, starts at %d: %w", s.topic, p, oldest, projection.ErrPositionExpired)
			}
			offsets[p] = 0
			continue
		}
		// after the end means that the topic was recreated
		if offset < oldest || offset > newest {
			return nil, faults.Errorf("offset %d of topic '%s' partition %d is not between %d and %d: %w",
				offset, s.topic, p, oldest, newest, projection.ErrPositionExpired)
		}
	}
	return offsets, nil
}

// End returns, as JSON, the end of each partition. See [projection.Tracker].
func (s *Subscriber[K]) End(ctx context.Context) (string, error) {
	partitions, err := s.partitions()
	if err != nil {
		return "", err
	}
	ends := map[int32]int64{}
	for _, p := range partitions {
		ends[p], err = s.getOffset(ctx, p, sarama.OffsetNewest)
		if err != nil {
			return "", faults.Errorf("getting newest offset of partition %d: %w", p, err)
		}
	}
	b, err := json.Marshal(ends, json.Deterministic(true))
	return string(b), faults.Wrap(err)
}

// Consumed reports whether the consumer group has committed all the messages before the end. See [projection.Tracker].
func (s *Subscriber[K]) Consumed(_ context.Context, projName, end string) (bool, error) {
	ends := map[int32]int64{}
	if err := json.Unmarshal([]byte(end), &ends); err != nil {
		return false, faults.Errorf("parsing the end '%s' of topic '%s': %w", end, s.topic, err)
	}
	gID := groupID(projName, s.topic)
	// it is not closed because that would close the client
	admin, err := sarama.NewClusterAdminFromClient(s.client)
	if err != nil {
		return false, faults.Errorf("creating Kafka admin: %w", err)
	}
	committed, err := admin.ListConsumerGroupOffsets(gID, map[string][]int32{s.topic: slices.Collect(maps.Keys(ends))})
	if err != nil {
		return false, faults.Errorf("getting offsets of consumer group '%s': %w", gID, err)
	}
	for p, offset := range ends {
		if offset == 0 {
			continue
		}
		block := committed.GetBlock(s.topic, p)
		if block == nil {
			return false, nil
		}
		if !errors.Is(block.Err, sarama.ErrNoError) {
			return false, faults.Errorf("getting offset of consumer group '%s' for partition %d: %w", gID, p, block.Err)
		}
		// The offsets can be trusted, since a consumer stops instead of skipping messages. Without a commit it is -1
		if block.Offset < offset {
			return false, nil
		}
	}
	return true, nil
}

// CanResume reports whether every partition has a committed offset for the projection
// and the topic still has all the messages after it.
func (s *Subscriber[K]) CanResume(ctx context.Context, projName string) (bool, error) {
	gID := groupID(projName, s.topic)
	// it is not closed because that would close the client
	admin, err := sarama.NewClusterAdminFromClient(s.client)
	if err != nil {
		return false, faults.Errorf("creating Kafka admin: %w", err)
	}
	partitions, err := s.partitions()
	if err != nil {
		return false, err
	}
	committed, err := admin.ListConsumerGroupOffsets(gID, map[string][]int32{s.topic: partitions})
	if err != nil {
		return false, faults.Errorf("getting offsets of consumer group '%s': %w", gID, err)
	}

	for _, p := range partitions {
		block := committed.GetBlock(s.topic, p)
		if block == nil {
			return false, nil
		}
		if !errors.Is(block.Err, sarama.ErrNoError) {
			return false, faults.Errorf("getting offset of consumer group '%s' for partition %d: %w", gID, p, block.Err)
		}
		oldest, err := s.getOffset(ctx, p, sarama.OffsetOldest)
		if err != nil {
			return false, faults.Errorf("getting oldest offset of partition %d: %w", p, err)
		}
		newest, err := s.getOffset(ctx, p, sarama.OffsetNewest)
		if err != nil {
			return false, faults.Errorf("getting newest offset of partition %d: %w", p, err)
		}
		// without a commit the offset is -1. An offset after the end means that the topic was recreated
		if block.Offset < 0 || block.Offset < oldest || block.Offset > newest {
			s.logger.Info("Cannot resume from the committed offset",
				"topic", s.topic, "consumer_group", gID, "partition", p,
				"committed", block.Offset, "oldest", oldest, "newest", newest,
			)
			return false, nil
		}
	}

	return true, nil
}

func groupID(projName, topic string) string {
	return fmt.Sprintf("%s_%s", projName, topic)
}

func (s *Subscriber[K]) StartConsumer(ctx context.Context, startTime *time.Time, projName string, handler projection.ConsumerHandler[K], options ...projection.ConsumerOption[K]) error {
	opts := projection.ConsumerOptions[K]{}
	for _, v := range options {
		v(&opts)
	}

	gID := groupID(projName, s.topic)
	logger := s.logger.With(
		"topic", s.topic,
		"consumer_group", gID,
	)

	var subPos map[int32]int64
	switch {
	case opts.StartPosition != "":
		var err error
		subPos, err = s.parsePosition(ctx, opts.StartPosition)
		if err != nil {
			return faults.Errorf("starting consumer group '%s': %w", gID, err)
		}
	case startTime != nil:
		var err error
		subPos, err = s.positions(ctx, *startTime)
		if err != nil {
			return faults.Errorf("getting partition positions '%s': %w", gID, err)
		}
	}

	group, err := sarama.NewConsumerGroupFromClient(gID, s.client)
	if err != nil {
		return faults.Errorf("creating consumer group '%s': %w", gID, err)
	}
	consumer := Consumer[K]{
		logger:   logger,
		sub:      s,
		opts:     opts,
		projName: projName,
		topic:    s.topic,
		handler:  handler,
		subPos:   subPos,
		ready:    make(chan error, 1),
	}

	return consumer.start(ctx, group)
}

// checkLost returns ErrMessagesLost if the topic removed messages of the claim that the group did not consume.
//
// Whether the offset expired while the group was consuming, stopped or rebalancing, Kafka does not continue from it.
// The client then silently starts from Consumer.Offsets.Initial, as it does for a partition without an offset.
func (c *Consumer[K]) checkLost(ctx context.Context, claim sarama.ConsumerGroupClaim) error {
	if claim.InitialOffset() >= 0 {
		return nil
	}

	p := claim.Partition()
	gID := groupID(c.projName, c.topic)
	// it is not closed because that would close the client
	admin, err := sarama.NewClusterAdminFromClient(c.sub.client)
	if err != nil {
		return faults.Errorf("creating Kafka admin: %w", err)
	}
	offsets, err := admin.ListConsumerGroupOffsets(gID, map[string][]int32{c.topic: {p}})
	if err != nil {
		return faults.Errorf("getting offsets of consumer group '%s': %w", gID, err)
	}
	block := offsets.GetBlock(c.topic, p)
	if block != nil && !errors.Is(block.Err, sarama.ErrNoError) {
		return faults.Errorf("getting offset of consumer group '%s' for partition %d: %w", gID, p, block.Err)
	}
	if block != nil && block.Offset >= 0 {
		return faults.Errorf("topic '%s' partition %d no longer has the offset %d: %w", c.topic, p, block.Offset, projection.ErrMessagesLost)
	}

	// Without an offset, it is a partition that was added to the topic. Nothing is lost if it is consumed from the start.
	at := sarama.OffsetOldest
	if claim.InitialOffset() == sarama.OffsetNewest {
		at = sarama.OffsetNewest
	}
	first, err := c.sub.getOffset(ctx, p, at)
	if err != nil {
		return faults.Errorf("getting the first offset of partition %d: %w", p, err)
	}
	if first > 0 {
		return faults.Errorf("topic '%s' partition %d has no committed offset and starts at %d: %w", c.topic, p, first, projection.ErrMessagesLost)
	}
	return nil
}

// start waits for the first successful setup or a terminal startup error.
// Sarama calls Setup again on every rebalance.
func (c *Consumer[K]) start(ctx context.Context, group sarama.ConsumerGroup) error {
	go func() {
		defer func() {
			if err := group.Close(); err != nil {
				c.logger.Error("Closing consumer group", log.Err(err))
			}
			if err := c.lostErr(); err != nil && ctx.Err() == nil {
				c.opts.Lost(err)
			}
		}()
		bo := backoff.NewExponentialBackOff()
		bo.MaxInterval = 10 * time.Second
		bo.MaxElapsedTime = 0
		for ctx.Err() == nil {
			err := group.Consume(ctx, []string{c.topic}, c)
			if c.lostErr() != nil {
				return
			}
			if err == nil {
				bo.Reset()
				continue
			}
			if ctx.Err() != nil || errors.Is(err, sarama.ErrClosedConsumerGroup) {
				c.signalReady(err)
				return
			}
			c.logger.Error("Error from consumer", log.Err(err))
			// a failure to start is returned to the caller, which can start it again
			if c.signalReady(err) {
				return
			}
			select {
			case <-time.After(bo.NextBackOff()):
			case <-ctx.Done():
			}
		}
	}()

	select {
	case err := <-c.ready:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// signalReady reports whether it was the first signal, which is the result of the start.
func (c *Consumer[K]) signalReady(err error) (first bool) {
	c.readyOnce.Do(func() {
		c.ready <- err
		first = true
	})
	return first
}

func (c *Consumer[K]) lostErr() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lost
}

// Consumer represents a Sarama consumer group consumer
type Consumer[K eventsourcing.ID] struct {
	logger    *slog.Logger
	sub       *Subscriber[K]
	opts      projection.ConsumerOptions[K]
	projName  string
	topic     string
	handler   projection.ConsumerHandler[K]
	ready     chan error
	readyOnce sync.Once

	mu     sync.RWMutex
	subPos map[int32]int64
	lost   error
}

func (c *Consumer[K]) SubPos() map[int32]int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return maps.Clone(c.subPos)
}

func (c *Consumer[K]) ClearSubPos() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.subPos = nil
}

// Setup is run at the beginning of a new session, before ConsumeClaim
func (c *Consumer[K]) Setup(session sarama.ConsumerGroupSession) (er error) {
	// Mark the consumer as ready
	defer c.signalReady(nil)

	subPos := c.SubPos()
	if subPos == nil {
		return nil
	}

	// resetting ALL partitions
	for part, pos := range subPos {
		c.logger.Info("Starting consumer from an offset",
			"from", pos,
			"topic", c.topic,
			"partition", part,
		)

		// both instructions are needed to cover both scenarios
		session.MarkOffset(c.topic, part, pos, "")  // only moves to point AFTER the last consumed message of this group is
		session.ResetOffset(c.topic, part, pos, "") // only moves to point BEFORE the last consumed message of this group is
	}
	// Other instances check the committed offsets to know if they can resume.
	session.Commit()
	// We need to clear the map, otherwise it will be used again in the next session
	c.ClearSubPos()

	return nil
}

// Cleanup is run at the end of a session, once all ConsumeClaim goroutines have exited
func (c *Consumer[K]) Cleanup(session sarama.ConsumerGroupSession) error {
	c.logger.Info("Shutting down consumer")
	return nil
}

// ConsumeClaim must start a consumer loop of ConsumerGroupClaim's Messages().
// Once the Messages() channel is closed, the Handler must finish its processing
// loop and exit.
func (c *Consumer[K]) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	if err := c.checkLost(session.Context(), claim); err != nil {
		if session.Context().Err() != nil {
			return nil
		}
		if !errors.Is(err, projection.ErrMessagesLost) {
			c.logger.Error("Failed to check if there are missing messages", "partition", claim.Partition(), log.Err(err))
			return err
		}
		if c.opts.Lost != nil {
			c.mu.Lock()
			c.lost = err
			c.mu.Unlock()
			// it ends the session
			return err
		}
		c.logger.Warn("Messages were lost. Consuming the ones that are left", "partition", claim.Partition(), log.Err(err))
	}

	// NOTE:
	// Do not move the code below to a goroutine.
	// The `ConsumeClaim` itself is called within a goroutine, see:
	// https://github.com/IBM/sarama/blob/main/consumer_group.go#L27-L29
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				c.logger.Debug("message channel was closed")
				return nil
			}

			evt, er := c.sub.codec.Decode(msg.Value)
			if er != nil {
				return faults.Errorf("unmarshal event '%s': %w", string(msg.Value), er)
			}
			if c.opts.Filter == nil || c.opts.Filter(evt) {
				// TODO should be configurable
				bo := backoff.NewExponentialBackOff()
				bo.MaxElapsedTime = 10 * time.Second

				err := backoff.Retry(func() error {
					er := c.handler(
						session.Context(),
						evt,
						uint32(msg.Partition+1),
						uint64(msg.Offset+1),
					)
					if session.Context().Err() != nil {
						return backoff.Permanent(er)
					}
					return er
				}, bo)
				if err != nil {
					return faults.Errorf("handling event with ID '%s': %w", evt.ID, err)
				}
			}

			session.MarkMessage(msg, "")
		// Should return when `session.Context()` is done.
		// If not, will raise `ErrRebalanceInProgress` or `read tcp <ip>:<port>: i/o timeout` when kafka rebalance. see:
		// https://github.com/IBM/sarama/issues/1192
		case <-session.Context().Done():
			return nil
		}
	}
}
