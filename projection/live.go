package projection

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/log"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/util"
)

const (
	// liveProgressInterval is how often the progress of a live projection is checked.
	liveProgressInterval = time.Minute
	// defaultRecoveryMargin is the same as the one of the replay
	defaultRecoveryMargin = time.Minute
)

// liveRecorder remembers the latest event that a projection handled from the message bus.
type liveRecorder[K eventsourcing.ID] struct {
	Projection[K]

	mu   sync.Mutex
	last eventid.EventID
}

func (r *liveRecorder[K]) Handle(ctx context.Context, m Message[K]) error {
	if err := r.Projection.Handle(ctx, m); err != nil {
		return err
	}
	if m.Meta.Kind == MessageKindLive {
		r.mu.Lock()
		defer r.mu.Unlock()
		if m.Message.ID.Compare(r.last) > 0 {
			r.last = m.Message.ID
		}
	}
	return nil
}

func (r *liveRecorder[K]) latest() eventid.EventID {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.last
}

// liveProgress saves up to where a live projection handled the events, so that a new catchup does not have to start
// where the last one ended, which can be long ago.
//
// The latest handled event is not enough, because the ones of another partition can be late or stuck. So, it takes note
// of the event and of the end of the message bus, and only when the projection has consumed everything until that end,
// in all the partitions and instances, is the event saved. What was not in the bus by then was published after it, and
// can only have an earlier ID by as much as the clocks differ and the events take to reach the bus: the margin.
//
// It has its own key because the tokens belong to the catchup, that another instance can be running.
type liveProgress struct {
	logger      *slog.Logger
	bus         Tracker
	latest      func() eventid.EventID
	projection  string
	topic       string
	resumeStore store.KVStore
	margin      time.Duration
}

func liveProgressKey(projection, topic string) string {
	return projection + ":" + topic + "#live"
}

func (l liveProgress) run(ctx context.Context) {
	ticker := time.NewTicker(liveProgressInterval)
	defer ticker.Stop()

	var end string
	var noted, saved eventid.EventID
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if end != "" {
			consumed, err := l.bus.Consumed(ctx, l.projection, end)
			if err == nil && consumed {
				err = l.save(ctx, noted)
			}
			if err != nil {
				if ctx.Err() == nil {
					l.logger.Warn("Failed to save the live progress. Trying again later", log.Err(err))
				}
				continue
			}
			if !consumed {
				continue
			}
			end, saved = "", noted
		}

		// the event has to be read before the end of the bus
		noted = l.latest()
		if noted.Compare(saved) <= 0 {
			continue
		}
		// the clock of its writer can be ahead
		if now := time.Now(); noted.Time().After(now) {
			noted = eventid.NewWithTime(now)
		}
		var err error
		end, err = l.bus.End(ctx)
		if err != nil {
			end = ""
			if ctx.Err() == nil {
				l.logger.Warn("Failed to get the end of the message bus. Trying again later", log.Err(err))
			}
		}
	}
}

func (l liveProgress) save(ctx context.Context, id eventid.EventID) error {
	id = before(id, l.margin)
	current, err := savedLiveProgress(ctx, l.resumeStore, l.projection, l.topic)
	if err != nil {
		return err
	}
	// another instance can be ahead
	if id.Compare(current) <= 0 {
		return nil
	}
	return faults.Wrap(l.resumeStore.Put(ctx, liveProgressKey(l.projection, l.topic), id.String()))
}

// savedLiveProgress returns the saved progress, with the margin already discounted, or zero if there is none.
func savedLiveProgress(ctx context.Context, resumeStore store.KVRStore, projection, topic string) (eventid.EventID, error) {
	data, err := resumeStore.Get(ctx, liveProgressKey(projection, topic))
	if errors.Is(err, store.ErrResumeTokenNotFound) || err == nil && data == "" {
		return eventid.Zero, nil
	}
	if err != nil {
		return eventid.Zero, faults.Errorf("getting the live progress: %w", err)
	}
	id, err := eventid.Parse(data)
	return id, faults.Wrapf(err, "parsing the live progress '%s'", data)
}

func recoveryMargin(options CatchUpOptions) time.Duration {
	return util.IfZero(options.RecoveryMargin, defaultRecoveryMargin)
}
