package projection

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/log"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/store"
)

// minPagesDuration is how long reading the pages can take without reading them again before the last part.
const minPagesDuration = time.Second

// handoff replays the event store and then consumes the message bus from a position recorded before the replay.
//
// An event is published after it is committed. So, if the replay did not see it, it is after the position.
// It does not depend on the clocks nor on how long a transaction takes. The design is in docs/design/replay-to-live.md.
type handoff[K eventsourcing.ID] struct {
	logger      *slog.Logger
	name        string
	topic       string
	esRepo      EventsRepository[K]
	splits      int
	subscriber  Consumer[K]
	bus         Positioner
	projection  Projection[K]
	resumeStore store.KVStore
	offset      time.Duration
	onLost      func(error)
}

// run replays the events after the given one and starts the consumer, which lives as long as workerCtx.
//
// An interrupted replay keeps its first position, since what it missed until then is only after that one.
func (h handoff[K]) run(ctx, workerCtx context.Context, after eventid.EventID, interrupted bool) error {
	var position string
	if interrupted {
		var err error
		position, err = h.savedPosition(ctx)
		if err != nil {
			return err
		}
	}

	for {
		if position == "" {
			// What was committed late, during a previous replay, can be before the new position.
			after = before(after, h.offset)
			if err := h.rewind(ctx, after); err != nil {
				return err
			}
			var err error
			position, err = h.newPosition(ctx)
			if err != nil {
				return err
			}
		}

		until, err := h.replay(ctx, after)
		if err != nil {
			return err
		}

		err = startConsuming(workerCtx, h.name, nil, h.subscriber, h.projection, WithStartPosition[K](position), WithLostHandler[K](h.onLost))
		if errors.Is(err, ErrPositionExpired) {
			h.logExpired(err)
			position, after = "", until
			continue
		}
		if err != nil {
			return faults.Errorf("starting to consume after catch up: %w", err)
		}
		if err := workerCtx.Err(); err != nil {
			// it may not have started
			return err
		}

		markAsDone(ctx, h.logger, h.resumeStore, h.projection.Name(), h.topic, h.splits, until)
		return nil
	}
}

func (h handoff[K]) positionKey() string {
	return h.projection.Name() + ":" + h.topic + "#position"
}

// savedPosition returns the position of an interrupted replay, or empty if it cannot be used.
func (h handoff[K]) savedPosition(ctx context.Context) (string, error) {
	position, err := h.resumeStore.Get(ctx, h.positionKey())
	if errors.Is(err, store.ErrResumeTokenNotFound) || err == nil && position == "" {
		return "", nil
	}
	if err != nil {
		return "", faults.Errorf("getting the position of the message bus: %w", err)
	}

	err = h.bus.CheckPosition(ctx, position)
	if errors.Is(err, ErrPositionExpired) {
		h.logExpired(err)
		return "", nil
	}
	if err != nil {
		return "", faults.Errorf("checking the position of the message bus: %w", err)
	}
	return position, nil
}

// rewind saves the progress from where the replay continues with a new position. It is saved before the position.
// Otherwise, a restart would find the new position and continue without going back.
func (h handoff[K]) rewind(ctx context.Context, after eventid.EventID) error {
	if after.IsZero() {
		// either there is nothing saved, or a split has to be replayed from the beginning
		return nil
	}
	for split := 1; split <= h.splits; split++ {
		err := saveResume(ctx, h.resumeStore, h.projection.Name(), h.topic, uint32(split), Token{EventID: after})
		if err != nil {
			return faults.Errorf("saving the progress of the catchup: %w", err)
		}
	}
	return nil
}

// newPosition records the position of the message bus. It is saved before any progress of the replay.
func (h handoff[K]) newPosition(ctx context.Context) (string, error) {
	position, err := h.bus.Position(ctx, h.offset)
	if err != nil {
		return "", faults.Errorf("getting the position of the message bus: %w", err)
	}
	if err := h.resumeStore.Put(ctx, h.positionKey(), position); err != nil {
		return "", faults.Errorf("saving the position of the message bus: %w", err)
	}
	h.logger.Info("Recorded the position of the message bus", "position", position)
	return position, nil
}

func (h handoff[K]) logExpired(err error) {
	h.logger.Warn("The message bus removed messages that were published during the catchup. "+
		"Continuing with a new position. An event can be missed if its transaction took longer than the start offset. "+
		"The messages should be kept for longer than a catchup takes",
		"startOffset", h.offset, log.Err(err))
}

// replay handles all the events after the given one, and returns the ID up to which they were read in pages.
func (h handoff[K]) replay(ctx context.Context, after eventid.EventID) (eventid.EventID, error) {
	reached := make([]eventid.EventID, h.splits)
	err := forEachSplit(ctx, h.logger, h.resumeStore, h.projection.Name(), h.topic, h.splits,
		func(ctx context.Context, split uint32, resumeCh chan<- resumeKV) error {
			until, err := h.replayPages(ctx, after, split, resumeCh)
			if err != nil {
				return err
			}
			reached[split-1] = until
			return h.replayRest(ctx, until, split)
		},
	)
	if err != nil {
		return eventid.Zero, err
	}

	until := reached[0]
	for _, id := range reached[1:] {
		if id.Compare(until) < 0 {
			until = id
		}
	}
	return until, nil
}

// replayPages handles the events that are not recent, saving the progress. It returns the ID that it reached.
//
// The recent ones are left out because an event can be committed after others with later IDs. If it was in a page
// that was already read, the next events of its aggregate would be handled without it.
func (h handoff[K]) replayPages(ctx context.Context, after eventid.EventID, split uint32, resumeCh chan<- resumeKV) (eventid.EventID, error) {
	for {
		start := time.Now()
		until := eventid.NewWithTime(start.Add(-h.offset))
		if after.Compare(until) < 0 {
			err := catching(ctx, h.logger, h.name, h.esRepo, after, until, uint32(h.splits), split, h.projection, resumeCh)
			if err != nil {
				return eventid.Zero, err
			}
			after = until
			// even without events, so that a restart does not have to read this split again
			select {
			case resumeCh <- resumeKV{eventID: after, partition: split}:
			case <-ctx.Done():
				return eventid.Zero, ctx.Err()
			}
		}
		// What was saved meanwhile is read in pages as well, so that the last part is small.
		if time.Since(start) <= max(h.offset, minPagesDuration) {
			return after, nil
		}
	}
}

// replayRest handles all the events after the given one, read by a single query to see one moment of the database.
// The progress is not saved, because events with earlier IDs can still be committed.
func (h handoff[K]) replayRest(ctx context.Context, after eventid.EventID, split uint32) error {
	filter := catchupFilter(h.projection.CatchUpOptions(), uint32(h.splits), split)
	events, err := h.esRepo.GetEvents(ctx, after, eventid.Max, 0, filter)
	if err != nil {
		return faults.Errorf("replaying the last events, from '%s': %w", after, err)
	}
	for _, e := range events {
		err := handleWithRetry(ctx, h.logger, h.projection, catchupMessage(h.name, split, sink.ToMessage(e)))
		if err != nil {
			return faults.Wrap(err)
		}
	}
	h.logger.Info("The last events were replayed", "split", split, "count", len(events))
	return nil
}

// before returns an ID that is earlier by the given duration, or zero if there are none.
func before(id eventid.EventID, d time.Duration) eventid.EventID {
	if id.IsZero() || id.Time().UnixMilli() <= d.Milliseconds() {
		return eventid.Zero
	}
	return id.OffsetTime(-d)
}
