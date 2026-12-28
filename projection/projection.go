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
	defaultUntilOffset          = time.Minute
	defaultCatchupWindow        = 3 * 24 * time.Hour // 3 days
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
//
// Catchup resumes from the earliest saved split position. Handlers must
// tolerate redelivery during recovery and the transition to live consumption.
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
			err := resume(ctx, logger, lockerFactory, esRepo, topic, catchupSplits, subscriber, projection, resumeStore)
			if err != nil {
				if errors.Is(err, ctx.Err()) {
					return nil
				}
				return faults.Wrap(err)
			}
			return nil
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
) error {
	if catchupSplits < 1 {
		return faults.New("catchup splits must be positive")
	}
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
	if catchUpWindow < 0 {
		return faults.New("catchup window must be positive")
	}
	after, catchup, err := catchupAfter(catchupCtx, topic, projection.Name(), resumeStore, uint32(catchupSplits))
	if err != nil {
		return faults.Wrap(err)
	}
	if err := catchupCtx.Err(); err != nil {
		return err
	}
	if !catchup {
		resumable, err := canResume(catchupCtx, subscriber, projection.Name(), after, catchUpWindow)
		if err != nil {
			return faults.Errorf("checking if the consumer can resume: %w", err)
		}
		if resumable {
			logger.Info("There is nothing to catchup. Starting consumer from the last position")
			return startConsuming(workerCtx, name, nil, subscriber, projection)
		}
		logger.Info("The message bus may no longer have all the events since the last position. Catching up", "after", after)
	}

	offset := util.IfZero(options.StartOffset, defaultUntilOffset)
	for {
		start := time.Now()
		until := eventid.NewWithTime(start).OffsetTime(-offset)

		if after.Compare(until) < 0 {
			resumeCh, flush := asyncSaveResumes(catchupCtx, logger, resumeStore, projection.Name(), topic)
			var wg sync.WaitGroup
			errsCh := make(chan error, catchupSplits)
			for split := 1; split <= catchupSplits; split++ {

				wg.Go(func() {

					err := catching[K](catchupCtx, logger, name, esRepo, after, until, uint32(catchupSplits), uint32(split), projection, resumeCh)
					if err != nil {
						if errors.Is(err, catchupCtx.Err()) {
							return
						}
						logger.Error("catching up projection", log.Err(err))
						cancel()
						errsCh <- err
						return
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
				return faults.Errorf("catching for all splits %d: %w", catchupSplits, err)
			}
		}

		if err := catchupCtx.Err(); err != nil {
			return err
		}
		// if the catch up took less than catchUpWindow we can safely exit and switch to the event bus
		if time.Since(start) < catchUpWindow {
			// The transition is internal. Only events reach the projection handler.
			startTime := until.Time().Add(-offset)
			err := startConsuming(workerCtx, name, &startTime, subscriber, projection)
			if err != nil {
				return faults.Errorf("starting to consume after catch up: %w", err)
			}

			logger.Info("Marking all catchup resumes as done")
			for split := 1; split <= catchupSplits; split++ {
				t := Token{Done: true, EventID: until}
				err := saveResume(ctx, resumeStore, projection.Name(), topic, uint32(split), t)
				if err != nil {
					if errors.Is(err, ctx.Err()) {
						break
					}
					logger.Error("Failed to save resume token",
						"projectionName", projection.Name(), "topic", topic, "partition", uint32(split),
						"token", t.String(),
						log.Err(err),
					)
				}
			}

			return nil
		}

		// All splits scanned through until, even those with no events to
		// checkpoint. Only a restart needs the persisted recovery positions.
		if after.Compare(until) < 0 {
			after = until
		}
	}
}

// canResume reports whether a projection that finished its catchup can go straight to the message bus.
func canResume[K eventsourcing.ID](ctx context.Context, subscriber Consumer[K], projectionName string, caughtUp eventid.EventID, window time.Duration) (bool, error) {
	if r, ok := subscriber.(Resumer); ok {
		return r.CanResume(ctx, projectionName)
	}
	return time.Since(caughtUp.Time()) < window, nil
}

func startConsuming[K eventsourcing.ID](
	ctx context.Context,
	name string,
	startTime *time.Time,
	subscriber Consumer[K],
	projection Projection[K],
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
	err := subscriber.StartConsumer(ctx, startTime, projection.Name(), handler)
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
	option := store.WithFilter(store.Filter{
		AggregateKinds: options.AggregateKinds,
		Discriminator:  options.Discriminator,
		Splits:         partitions,
		SplitIDs:       []uint32{partition},
	})

	var lastTime sync.Map

	updateResumeInterval := util.IfZero(options.UpdateResumeInterval, defaultUpdateResumeInterval)

	handle := func(ctx context.Context, msg *sink.Message[K]) error {
		err := handleWithRetry(ctx, logger, projection, Message[K]{
			Meta: Meta{
				Name:      name,
				Kind:      MessageKindCatchup,
				Partition: partition,
			},
			Message: msg,
		})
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

// handleWithRetry handles a replayed event, trying again until it succeeds or the context is done.
// The events after it have to wait, as they do when the message bus delivers an event again.
func handleWithRetry[K eventsourcing.ID](ctx context.Context, logger *slog.Logger, projection Projection[K], msg Message[K]) error {
	bo := backoff.NewExponentialBackOff()
	bo.InitialInterval = 100 * time.Millisecond
	bo.MaxInterval = 10 * time.Second
	bo.MaxElapsedTime = 0 // never gives up

	return backoff.RetryNotify(
		func() error {
			if err := ctx.Err(); err != nil {
				return backoff.Permanent(err)
			}
			return projection.Handle(ctx, msg)
		},
		backoff.WithContext(bo, ctx),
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
