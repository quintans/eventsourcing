package worker

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"

	"github.com/quintans/faults"
	"github.com/teris-io/shortid"

	"github.com/quintans/eventsourcing/dist"
	"github.com/quintans/eventsourcing/log"
)

type Task func(ctx context.Context) error

var _ Worker = (*RunWorker)(nil)

// RunWorker is responsible for refreshing the lease
type RunWorker struct {
	logger     *slog.Logger
	name       string
	group      string
	locker     dist.Locker
	task       Task
	cancel     context.CancelFunc
	cancelLock context.CancelFunc
	// run identifies the current execution, so that a late signal from a previous execution does not stop the current one.
	run uint64
	mu  sync.RWMutex
}

func NewRun(logger *slog.Logger, name, group string, locker dist.Locker, task Task) *RunWorker {
	return newRunWorker(logger, name, group, locker, task)
}

func newRunWorker(logger *slog.Logger, name, group string, locker dist.Locker, task Task) *RunWorker {
	logger = logger.With(
		"id", "worker-"+shortid.MustGenerate(),
		"name", name,
	)
	return &RunWorker{
		logger: logger,
		name:   name,
		group:  group,
		locker: locker,
		task:   task,
	}
}

func (w *RunWorker) Name() string {
	return w.name
}

func (w *RunWorker) Group() string {
	return w.group
}

func (w *RunWorker) IsRunning() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.isRunning()
}

func (w *RunWorker) isRunning() bool {
	return w.cancel != nil
}

// Start attempts to execute the worker in a separate goroutine.
// It returns true if it able to acquire the lock to execute, false otherwise.
func (w *RunWorker) Start(ctx context.Context) (bool, error) {
	if w.IsRunning() {
		return true, nil
	}

	if w.locker != nil {
		ctx, cancel := context.WithCancel(ctx)
		release, err := w.locker.Lock(ctx)
		if err != nil {
			cancel()
			if errors.Is(err, dist.ErrLockAlreadyAcquired) {
				return false, nil
			} else if errors.Is(err, dist.ErrLockAlreadyHeld) {
				return true, nil
			} else {
				return false, faults.Wrap(err)
			}
		}
		w.mu.Lock()
		w.cancelLock = cancel
		run := w.start(ctx)
		w.mu.Unlock()
		go func() {
			// the lock was lost or released
			<-release.Done()
			w.stopRun(context.Background(), run)
		}()
		return true, nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	// another Start may have won the race since the check above
	if !w.isRunning() {
		w.start(ctx)
	}
	return true, nil
}

func (w *RunWorker) Stop(ctx context.Context) {
	w.mu.Lock()
	w.stop(ctx)
	w.mu.Unlock()
}

// stopRun stops the worker only if it is still in the given execution.
func (w *RunWorker) stopRun(ctx context.Context, run uint64) {
	w.mu.Lock()
	if w.run == run {
		w.stop(ctx)
	}
	w.mu.Unlock()
}

func (w *RunWorker) stop(ctx context.Context) {
	if w.isRunning() {
		w.logger.Info("Stopping worker")
		w.cancel()
		if w.locker != nil {
			err := w.locker.Unlock(ctx)
			// when the lock is lost, it is already released
			if err != nil && !errors.Is(err, dist.ErrLockNotHeld) {
				w.logger.Error("Failed to unlock worker", log.Err(err))
			}
			w.cancelLock()
		}
		w.cancel = nil
	}
}

// start launches the task and returns the identifier of this execution. It must be called with the lock held.
func (w *RunWorker) start(ctx context.Context) uint64 {
	ctx, cancel := context.WithCancel(ctx)

	w.logger.Info("Starting worker")

	w.run++
	run := w.run
	go func() {
		err := w.task(ctx)
		if err != nil {
			w.logger.Error("Error while running", log.Err(err))
			w.stopRun(context.Background(), run)
			return
		}
	}()
	w.cancel = cancel

	return run
}

func (w *RunWorker) IsBalanceable() bool {
	return w.locker != nil
}

type PartitionSlot struct {
	From uint32
	To   uint32
}

func (ps PartitionSlot) Size() uint32 {
	return ps.To - ps.From + 1
}

func ParseSlots(slots []string) ([]PartitionSlot, error) {
	pslots := make([]PartitionSlot, len(slots))
	for k, v := range slots {
		s, err := ParseSlot(v)
		if err != nil {
			return nil, err
		}
		pslots[k] = s
	}
	return pslots, nil
}

func ParseSlot(slot string) (PartitionSlot, error) {
	ps := strings.Split(slot, "-")
	if len(ps) > 2 {
		return PartitionSlot{}, faults.Errorf("invalid partition slot '%s': expecting <from>-<to> or <partition>", slot)
	}
	s := PartitionSlot{}
	from, err := strconv.Atoi(ps[0])
	if err != nil {
		return PartitionSlot{}, faults.Wrap(err)
	}
	s.From = uint32(from)
	if len(ps) == 2 {
		to, err := strconv.Atoi(ps[1])
		if err != nil {
			return PartitionSlot{}, faults.Wrap(err)
		}
		s.To = uint32(to)
	} else {
		s.To = s.From
	}
	return s, nil
}
