package projection

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/quintans/eventsourcing"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/log"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util"
	"github.com/quintans/eventsourcing/worker"
)

const (
	defaultUntilOffset   = time.Minute
	defaultCatchupWindow = 3 * 24 * time.Hour // 3 days
	// recoveryDelay is the wait before recovering from lost messages, so that it does not run in a loop
	recoveryDelay               = time.Second
	resumeBuffer                = 1_000
	defaultUpdateResumeInterval = time.Second
)

type resumeKV struct {
	eventID   eventid.EventID
	partition uint32
}

// Project creates a subscriber to an event stream and process all events.
//
// It will check if it needs to do a catch up.
// If so, it will try acquire a lock and run a projection catchup.
// If it is unable to acquire the lock because it is held by another process, it will wait for its release.
// In the end it will fire up the subscribers.
// All this will happen in a separate go routine allowing the service to completely start up.
//
// If the handler fails, the same event is tried again until it succeeds or the worker is stopped.
// If the event store, the message bus or the resume store fail, the catchup continues from its last saved progress.
//
// Catchup resumes from the earliest saved split position. Handlers must
// tolerate redelivery during recovery and the transition to live consumption.
// While it is live, the progress is also saved periodically, if the subscriber is a [Tracker]. If the message bus loses
// messages that the projection needs, the catchup starts from there, less [CatchUpOptions.RecoveryMargin].
// If the subscriber is a [Positioner], everything that is published during the catchup is delivered again after it.
func Project[K eventsourcing.ID](
	logger *slog.Logger,
	lockerFactory LockerFactory,
	esRepo EventsRepository[K],
	subscriber Consumer[K],
	projection Projection[K],
	resumeStore store.KVStore,
	catchupSplits int,
) *worker.RunWorker {
	topic := subscriber.Topic()
	workerName := fmt.Sprintf("%s-%s", projection.Name(), topic)
	logger = logger.With(
		"projection", projection.Name(),
	)

	return worker.NewRun(
		logger,
		workerName,
		projection.Name(),
		nil,
		func(ctx context.Context) error {
			// we use the partitions from the subscriber as a convenient way of distributing the catchup
			if catchupSplits < 1 {
				return faults.New("catchup splits must be positive")
			}
			if projection.CatchUpOptions().CatchUpWindow < 0 {
				return faults.New("catchup window must be positive")
			}
			if projection.CatchUpOptions().RecoveryMargin < 0 {
				return faults.New("recovery margin must be positive")
			}
			run := func(recovering bool) error {
				// stops whatever is left of this run before the next one
				ctx, cancel := context.WithCancel(ctx)
				defer cancel()

				// a consumer calls it once, but it can be started more than once until it works
				lost := make(chan error, 1)
				onLost := func(err error) {
					select {
					case lost <- err:
					default:
					}
				}
				recorder := &liveRecorder[K]{Projection: projection}
				err := retryForever(
					ctx,
					func() error {
						return resume(ctx, logger, lockerFactory, esRepo, topic, catchupSplits, subscriber, recorder, resumeStore, recovering, onLost)
					},
					func(err error, wait time.Duration) {
						logger.Error("Failed to start the projection. Trying again", "wait", wait, log.Err(err))
					},
				)
				if err != nil {
					return err
				}
				if bus, ok := subscriber.(Tracker); ok {
					live := liveProgress{
						logger:      logger,
						bus:         bus,
						latest:      recorder.latest,
						projection:  projection.Name(),
						topic:       topic,
						resumeStore: resumeStore,
						margin:      recoveryMargin(projection.CatchUpOptions()),
					}
					var wg sync.WaitGroup
					wg.Go(func() { live.run(ctx) })
					defer wg.Wait()
					defer cancel()
				}
				select {
				case err := <-lost:
					return err
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			for recovering := false; ; recovering = true {
				err := run(recovering)
				if ctx.Err() != nil {
					return nil
				}
				logger.Warn("The message bus removed messages before the projection consumed them. "+
					"Checking if they have to come from the event store", log.Err(err))
				select {
				case <-time.After(recoveryDelay):
				case <-ctx.Done():
					return nil
				}
			}
		},
	)
}

func asyncSaveResumes(ctx context.Context, logger *slog.Logger, resumeStore store.KVStore, projName, topic string) (chan<- resumeKV, func()) {
	resumeCh := make(chan resumeKV, resumeBuffer)
	done := make(chan struct{})

	// saves into the resume db. It is fine if it sporadically fails. It will just pickup from there
	go func() {
		defer close(done)
		for kv := range resumeCh {
			t := Token{EventID: kv.eventID}
			err := saveResume(ctx, resumeStore, projName, topic, kv.partition, t)
			if err != nil {
				if errors.Is(err, ctx.Err()) {
					return
				}
				logger.Error("Failed to save resume token",
					"prjName", projName, "topic", topic, "partition", kv.partition,
					"token", t.String(),
					log.Err(err),
				)
			}
		}
	}()
	// Only the coordinator closes the queue, after all replay workers exit.
	return resumeCh, func() {
		close(resumeCh)
		<-done
	}
}

// resume first applies all events needed to catchup up to the subscription and then start consuming from the stream.
//
// If we have multiple replicas for one subscription, we will have only one catch up running.
//
// It is also used for recovering from messages lost by the consumer, which calls onLost when that happens.
func resume[K eventsourcing.ID](
	ctx context.Context,
	logger *slog.Logger,
	lockerFactory LockerFactory,
	esRepo EventsRepository[K],
	topic string,
	catchupSplits int,
	subscriber Consumer[K],
	projection Projection[K],
	resumeStore store.KVStore,
	recovering bool,
	onLost func(error),
) error {
	// Releasing the catchup lock cancels its context. Live consumers belong
	// to the worker and must outlive that lock.
	workerCtx := ctx
	if lockerFactory != nil {
		name := fmt.Sprintf("%s:%s-lock", projection.Name(), topic)
		locker := lockerFactory(name)

		var err error
		if locker != nil {
			// lock for catchup
			ctx, err = locker.WaitForLock(ctx)
			if err != nil {
				return faults.Wrap(err)
			}

			defer func() {
				er := locker.Unlock(context.Background())
				if er != nil {
					logger.Error("unlock on catchUp", log.Err(er))
				}
			}()
		}
	}

	options := projection.CatchUpOptions()
	catchUpWindow := util.IfZero(options.CatchUpWindow, defaultCatchupWindow)

	catchupCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	name := fmt.Sprintf("%s:%s", projection.Name(), topic)
	after, catchup, err := catchupAfter(catchupCtx, topic, projection.Name(), resumeStore, uint32(catchupSplits))
	if err != nil {
		return faults.Wrap(err)
	}
	if err := catchupCtx.Err(); err != nil {
		return err
	}
	if !catchup {
		resumable, err := canResume(catchupCtx, subscriber, projection.Name(), after, catchUpWindow, recovering)
		if err != nil {
			return faults.Errorf("checking if the consumer can resume: %w", err)
		}
		if resumable {
			logger.Info("There is nothing to catchup. Starting consumer from the last position")
			return startConsuming(workerCtx, name, nil, subscriber, projection, WithLostHandler[K](onLost))
		}
		// Only here. An interrupted catchup has to continue from its own progress.
		live, err := savedLiveProgress(catchupCtx, resumeStore, projection.Name(), topic)
		if err != nil {
			return err
		}
		if live.Compare(after) > 0 {
			after = live
		}
		logger.Info("The message bus may no longer have all the events since the last position. Catching up", "after", after)
	}

	offset := util.IfZero(options.StartOffset, defaultUntilOffset)
	if bus, ok := subscriber.(Positioner); ok {
		h := handoff[K]{
			logger:      logger,
			name:        name,
			topic:       topic,
			esRepo:      esRepo,
			splits:      catchupSplits,
			subscriber:  subscriber,
			bus:         bus,
			projection:  projection,
			resumeStore: resumeStore,
			offset:      offset,
			onLost:      onLost,
		}
		return h.run(catchupCtx, workerCtx, after, catchup)
	}

	for {
		start := time.Now()
		until := eventid.NewWithTime(start).OffsetTime(-offset)

		if after.Compare(until) < 0 {
			err := forEachSplit(catchupCtx, logger, resumeStore, projection.Name(), topic, catchupSplits,
				func(ctx context.Context, split uint32, resumeCh chan<- resumeKV) error {
					return catching[K](ctx, logger, name, esRepo, after, until, uint32(catchupSplits), split, projection, resumeCh)
				},
			)
			if err != nil {
				return err
			}
		}

		if err := catchupCtx.Err(); err != nil {
			return err
		}
		// if the catch up took less than catchUpWindow we can safely exit and switch to the event bus
		if time.Since(start) < catchUpWindow {
			// The transition is internal. Only events reach the projection handler.
			startTime := until.Time().Add(-offset)
			err := startConsuming(workerCtx, name, &startTime, subscriber, projection, WithLostHandler[K](onLost))
			if err != nil {
				return faults.Errorf("starting to consume after catch up: %w", err)
			}

			markAsDone(ctx, logger, resumeStore, projection.Name(), topic, catchupSplits, until)
			return nil
		}

		// All splits scanned through until, even those with no events to
		// checkpoint. Only a restart needs the persisted recovery positions.
		if after.Compare(until) < 0 {
			after = until
		}
	}
}

// forEachSplit replays the splits in parallel, saving their progress. If one fails, the others are canceled.
func forEachSplit(
	ctx context.Context,
	logger *slog.Logger,
	resumeStore store.KVStore,
	projName, topic string,
	splits int,
	replay func(ctx context.Context, split uint32, resumeCh chan<- resumeKV) error,
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	resumeCh, flush := asyncSaveResumes(ctx, logger, resumeStore, projName, topic)
	var wg sync.WaitGroup
	errsCh := make(chan error, splits)
	for split := 1; split <= splits; split++ {
		wg.Go(func() {
			err := replay(ctx, uint32(split), resumeCh)
			if err != nil {
				if errors.Is(err, ctx.Err()) {
					return
				}
				logger.Error("catching up projection", log.Err(err))
				errsCh <- err
				cancel()
			}
		})
	}
	wg.Wait()
	flush()
	close(errsCh)

	var err error
	for e := range errsCh {
		err = errors.Join(err, e)
	}
	if err != nil {
		return faults.Errorf("catching for all splits %d: %w", splits, err)
	}
	return ctx.Err()
}

// markAsDone saves that the catchup of all the splits is done. If it fails, the next start does a catchup.
func markAsDone(ctx context.Context, logger *slog.Logger, resumeStore store.KVStore, projName, topic string, splits int, until eventid.EventID) {
	logger.Info("Marking all catchup resumes as done")
	for split := 1; split <= splits; split++ {
		t := Token{Done: true, EventID: until}
		err := saveResume(ctx, resumeStore, projName, topic, uint32(split), t)
		if err != nil {
			if errors.Is(err, ctx.Err()) {
				return
			}
			logger.Error("Failed to save resume token",
				"projectionName", projName, "topic", topic, "partition", uint32(split),
				"token", t.String(),
				log.Err(err),
			)
		}
	}
}

// retryForever calls the function, waiting longer after each failure, until it succeeds or the context is done.
func retryForever(ctx context.Context, fn func() error, failed func(err error, wait time.Duration)) error {
	bo := backoff.NewExponentialBackOff()
	bo.InitialInterval = 100 * time.Millisecond
	bo.MaxInterval = 10 * time.Second
	bo.MaxElapsedTime = 0 // never gives up

	return backoff.RetryNotify(
		func() error {
			if err := ctx.Err(); err != nil {
				return backoff.Permanent(err)
			}
			return fn()
		},
		backoff.WithContext(bo, ctx),
		failed,
	)
}

// canResume reports whether a projection that finished its catchup can go straight to the message bus.
func canResume[K eventsourcing.ID](ctx context.Context, subscriber Consumer[K], projectionName string, caughtUp eventid.EventID, window time.Duration, recovering bool) (bool, error) {
	if r, ok := subscriber.(Resumer); ok {
		return r.CanResume(ctx, projectionName)
	}
	// after losing messages, the time says nothing
	return !recovering && time.Since(caughtUp.Time()) < window, nil
}

func startConsuming[K eventsourcing.ID](
	ctx context.Context,
	name string,
	startTime *time.Time,
	subscriber Consumer[K],
	projection Projection[K],
	options ...ConsumerOption[K],
) error {
	handler := func(ctx context.Context, msg *sink.Message[K], partition uint32, seq uint64) error {
		er := projection.Handle(ctx, Message[K]{
			Meta: Meta{
				Name:      name,
				Kind:      MessageKindLive,
				Partition: partition,
				Sequence:  seq,
			},
			Message: msg,
		})
		if er != nil {
			return faults.Wrap(er)
		}

		return nil
	}
	err := subscriber.StartConsumer(ctx, startTime, projection.Name(), handler, options...)
	if err != nil {
		if errors.Is(err, ctx.Err()) {
			return nil
		}
		return faults.Errorf("starting consumer: %w", err)
	}

	return nil
}

// catchupAfter returns the earliest split position and whether any split
// still needs catchup. A missing token requires replay from the beginning.
func catchupAfter(ctx context.Context, topic, projectionName string, resumeStore store.KVRStore, catchupSplits uint32) (eventid.EventID, bool, error) {
	var after eventid.EventID
	var catchup bool
	for i := uint32(1); i <= catchupSplits; i++ {
		token, err := getSavedToken(ctx, topic, i, projectionName, resumeStore)
		if err != nil {
			return eventid.Zero, false, faults.Wrap(err)
		}
		if !token.Done {
			catchup = true
		}

		if i == 1 || after.Compare(token.EventID) > 0 {
			after = token.EventID
		}
	}

	return after, catchup, nil
}

func catching[K eventsourcing.ID](
	ctx context.Context,
	logger *slog.Logger,
	name string,
	esRepo EventsRepository[K],
	after eventid.EventID,
	until eventid.EventID,
	partitions, partition uint32,
	projection Projection[K],
	resumeCh chan<- resumeKV,
) error {
	logger.Info("Catching up events", "startAt", after)
	options := projection.CatchUpOptions()

	playOptions := []Option[K]{}
	if options.BatchSize > 0 {
		playOptions = append(playOptions, WithBatchSize[K](options.BatchSize))
	}

	player := NewPlayer(esRepo, playOptions...)

	logger.Info("Replaying all events from the event store", "from", after, "until", until, "time", until.Time())
	option := store.WithFilter(catchupFilter(options, partitions, partition))

	var lastTime sync.Map

	updateResumeInterval := util.IfZero(options.UpdateResumeInterval, defaultUpdateResumeInterval)

	handle := func(ctx context.Context, msg *sink.Message[K]) error {
		err := handleWithRetry(ctx, logger, projection, catchupMessage(name, partition, msg))
		if err != nil {
			return faults.Wrap(err)
		}

		v, ok := lastTime.Load(partition)
		if !ok || time.Since(v.(time.Time)) >= updateResumeInterval {
			select {
			case resumeCh <- resumeKV{eventID: msg.ID, partition: partition}:
			case <-ctx.Done():
				return ctx.Err()
			}
			lastTime.Store(partition, time.Now())
		}

		return nil
	}

	var err error
	_, count, err := player.Replay(ctx, handle, after, until, option)
	if err != nil {
		return faults.Errorf("replaying events from '%s' until '%s': %w", after, until, err)
	}

	logger.Info("All events replayed for the catchup.", "count", count)

	return nil
}

func catchupFilter(options CatchUpOptions, splits, split uint32) store.Filter {
	return store.Filter{
		AggregateKinds: options.AggregateKinds,
		Discriminator:  options.Discriminator,
		Splits:         splits,
		SplitIDs:       []uint32{split},
	}
}

func catchupMessage[K eventsourcing.ID](name string, split uint32, msg *sink.Message[K]) Message[K] {
	return Message[K]{
		Meta: Meta{
			Name:      name,
			Kind:      MessageKindCatchup,
			Partition: split,
		},
		Message: msg,
	}
}

// handleWithRetry handles a replayed event, trying again until it succeeds or the context is done.
// The events after it have to wait, as they do when the message bus delivers an event again.
func handleWithRetry[K eventsourcing.ID](ctx context.Context, logger *slog.Logger, projection Projection[K], msg Message[K]) error {
	return retryForever(
		ctx,
		func() error { return projection.Handle(ctx, msg) },
		func(err error, wait time.Duration) {
			logger.Error("Failed to handle a replayed event. Trying again",
				"eventID", msg.Message.ID, "kind", msg.Message.Kind, "partition", msg.Meta.Partition, "wait", wait, log.Err(err))
		},
	)
}

func getSavedToken(ctx context.Context, topic string, partition uint32, prjName string, resumeStore store.KVRStore) (Token, error) {
	resume, err := NewResumeKey(prjName, topic, partition)
	if err != nil {
		return Token{}, faults.Wrap(err)
	}

	data, err := resumeStore.Get(ctx, resume.String())
	if errors.Is(err, store.ErrResumeTokenNotFound) {
		return Token{}, nil
	}

	if err != nil {
		return Token{}, faults.Wrap(err)
	}

	token, err := ParseToken(data)
	if err != nil {
		return Token{}, faults.Wrap(err)
	}

	return token, faults.Wrap(err)
}

func saveResume(ctx context.Context, resumeStore store.KVStore, prjName, topic string, partition uint32, t Token) (e error) {
	defer faults.Catch(&e, "saveResume(prjName=%s, topic=%s, partition=%d)", prjName, topic, partition)

	resume, err := NewResumeKey(prjName, topic, partition)
	if err != nil {
		return faults.Wrap(err)
	}

	return resumeStore.Put(ctx, resume.String(), t.String())
}
