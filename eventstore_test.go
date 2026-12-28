package eventsourcing_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/test/storetests"
	"github.com/quintans/eventsourcing/util/ids"
)

// memRepo is an event store repository that keeps everything in memory.
type memRepo struct {
	mu        sync.Mutex
	keys      map[string]bool
	snapshots bool
	events    map[ids.AggID][]*eventsourcing.Event[ids.AggID]
	snaps     map[ids.AggID][]eventsourcing.Snapshot[ids.AggID]
	// afterVersions records the versions that the events were asked from
	afterVersions []int
	// errors to fail with
	saveErr, snapErr, loadSnapErr error
}

func newMemRepo(snapshots bool) *memRepo {
	return &memRepo{
		keys:      map[string]bool{},
		snapshots: snapshots,
		events:    map[ids.AggID][]*eventsourcing.Event[ids.AggID]{},
		snaps:     map[ids.AggID][]eventsourcing.Snapshot[ids.AggID]{},
	}
}

func (r *memRepo) SaveEvent(_ context.Context, rec *eventsourcing.EventRecord[ids.AggID]) (eventid.EventID, uint32, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.saveErr != nil {
		return eventid.Zero, 0, r.saveErr
	}
	stream := r.events[rec.AggregateID]
	if int(rec.Version) != len(stream) {
		return eventid.Zero, 0, eventsourcing.ErrConcurrentModification
	}
	if rec.IdempotencyKey != "" {
		key := rec.AggregateID.String() + rec.IdempotencyKey
		if r.keys[key] {
			return eventid.Zero, 0, eventsourcing.ErrConcurrentModification
		}
		r.keys[key] = true
	}
	var id eventid.EventID
	version := rec.Version
	for _, d := range rec.Details {
		version++
		id = d.ID
		stream = append(stream, &eventsourcing.Event[ids.AggID]{
			ID:               d.ID,
			AggregateID:      rec.AggregateID,
			AggregateVersion: version,
			AggregateKind:    rec.AggregateKind,
			Kind:             d.Kind,
			Body:             d.Body,
			Metadata:         rec.Metadata,
			CreatedAt:        rec.CreatedAt,
		})
	}
	r.events[rec.AggregateID] = stream
	return id, version, nil
}

func (r *memRepo) HasIdempotencyKey(_ context.Context, id ids.AggID, key string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.keys[id.String()+key], nil
}

func (r *memRepo) GetSnapshot(_ context.Context, id ids.AggID) (eventsourcing.Snapshot[ids.AggID], error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loadSnapErr != nil {
		return eventsourcing.Snapshot[ids.AggID]{}, r.loadSnapErr
	}
	snaps := r.snaps[id]
	if len(snaps) == 0 {
		return eventsourcing.Snapshot[ids.AggID]{}, nil
	}
	return snaps[len(snaps)-1], nil
}

func (r *memRepo) IsSnapshotEnabled() bool {
	return r.snapshots
}

func (r *memRepo) SaveSnapshot(_ context.Context, snap *eventsourcing.Snapshot[ids.AggID]) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.snapErr != nil {
		return r.snapErr
	}
	r.snaps[snap.AggregateID] = append(r.snaps[snap.AggregateID], *snap)
	return nil
}

func (r *memRepo) GetAggregateEvents(_ context.Context, id ids.AggID, snapVersion int) ([]*eventsourcing.Event[ids.AggID], error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.afterVersions = append(r.afterVersions, snapVersion)
	var out []*eventsourcing.Event[ids.AggID]
	for _, e := range r.events[id] {
		if int(e.AggregateVersion) > snapVersion {
			out = append(out, e)
		}
	}
	return out, nil
}

func (r *memRepo) Forget(_ context.Context, req eventsourcing.ForgetRequest[ids.AggID], forget func(eventsourcing.Kind, []byte) ([]byte, error)) error {
	for _, e := range r.events[req.AggregateID] {
		if e.Kind != req.EventKind {
			continue
		}
		body, err := forget(e.Kind, e.Body)
		if err != nil {
			return err
		}
		e.Body = body
	}
	var snaps []eventsourcing.Snapshot[ids.AggID]
	for _, s := range r.snaps[req.AggregateID] {
		body, err := forget(s.AggregateKind, s.Body)
		if errors.Is(err, eventsourcing.ErrDiscardSnapshot) {
			continue
		}
		if err != nil {
			return err
		}
		s.Body = body
		snaps = append(snaps, s)
	}
	r.snaps[req.AggregateID] = snaps
	return nil
}

func (r *memRepo) MigrateInPlaceCopyReplace(
	context.Context, int, uint32,
	func(eventsourcing.Aggregater[ids.AggID], *eventsourcing.Event[ids.AggID]) error,
	eventsourcing.Codec[ids.AggID], eventsourcing.MigrationHandler[ids.AggID],
	eventsourcing.Kind, eventsourcing.Kind, ...eventsourcing.Kind,
) error {
	return nil
}

func newAccountStore(t *testing.T, repo *memRepo, options ...eventsourcing.EsOption) eventsourcing.EventStore[*test.Account, ids.AggID, *ids.AggID] {
	t.Helper()
	es, err := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec(), options...)
	require.NoError(t, err)
	return es
}

func createAccount(t *testing.T, es eventsourcing.EventStore[*test.Account, ids.AggID, *ids.AggID]) ids.AggID {
	t.Helper()
	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, acc.Deposit(10))
	require.NoError(t, es.Create(t.Context(), acc))
	return acc.GetID()
}

func deposit(money int64) func(*test.Account) (*test.Account, error) {
	return func(a *test.Account) (*test.Account, error) {
		return a, a.Deposit(money)
	}
}

func TestCreateAndRetrieve(t *testing.T) {
	repo := newMemRepo(false)
	es := newAccountStore(t, repo)
	id := createAccount(t, es)

	acc, err := es.Retrieve(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, id, acc.GetID())
	require.Equal(t, int64(110), acc.Balance())
	require.Equal(t, "Paulo", acc.Owner())
	require.Equal(t, test.OPEN, acc.Status())

	// the events are saved with consecutive versions and increasing IDs
	stream := repo.events[id]
	require.Len(t, stream, 2)
	require.Equal(t, []uint32{1, 2}, []uint32{stream[0].AggregateVersion, stream[1].AggregateVersion})
	require.Negative(t, stream[0].ID.Compare(stream[1].ID))
	require.Equal(t, test.KindAccount, stream[0].AggregateKind)
}

func TestRetrieveUnknownAggregate(t *testing.T) {
	es := newAccountStore(t, newMemRepo(false))

	_, err := es.Retrieve(t.Context(), ids.New())
	require.ErrorIs(t, err, eventsourcing.ErrUnknownAggregateID)

	err = es.Update(t.Context(), ids.New(), deposit(1))
	require.ErrorIs(t, err, eventsourcing.ErrUnknownAggregateID)
}

func TestAnAggregateWithoutChangesIsNotSaved(t *testing.T) {
	repo := newMemRepo(false)
	es := newAccountStore(t, repo)
	id := createAccount(t, es)

	err := es.Update(t.Context(), id, func(a *test.Account) (*test.Account, error) { return a, nil })
	require.NoError(t, err)
	require.Len(t, repo.events[id], 2)
}

func TestUpdateIsNotSavedWhenTheHandlerFails(t *testing.T) {
	repo := newMemRepo(false)
	es := newAccountStore(t, repo)
	id := createAccount(t, es)

	failure := errors.New("not today")
	err := es.Update(t.Context(), id, func(a *test.Account) (*test.Account, error) {
		_ = a.Deposit(5)
		return a, failure
	})
	require.ErrorIs(t, err, failure)
	require.Len(t, repo.events[id], 2)
}

func TestUpdateOfAStaleAggregateFails(t *testing.T) {
	repo := newMemRepo(false)
	es := newAccountStore(t, repo)
	id := createAccount(t, es)

	// the aggregate is changed by someone else between being loaded and being saved
	err := es.Update(t.Context(), id, func(a *test.Account) (*test.Account, error) {
		require.NoError(t, es.Update(t.Context(), id, deposit(1)))
		return a, a.Deposit(2)
	})
	require.ErrorIs(t, err, eventsourcing.ErrConcurrentModification)

	acc, err := es.Retrieve(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, int64(111), acc.Balance(), "only the first change is saved")
}

func TestSnapshots(t *testing.T) {
	repo := newMemRepo(true)
	es := newAccountStore(t, repo, eventsourcing.EsSnapshotThreshold(3))

	// 2 events, below the threshold
	id := createAccount(t, es)
	require.Empty(t, repo.snaps[id])

	// 2 more events since there is no snapshot: 4 events were applied to load and change it
	require.NoError(t, es.Update(t.Context(), id, func(a *test.Account) (*test.Account, error) {
		_ = a.Deposit(1)
		return a, a.Deposit(2)
	}))
	require.Len(t, repo.snaps[id], 1)
	snap := repo.snaps[id][0]
	require.Equal(t, uint32(4), snap.AggregateVersion)
	require.Equal(t, test.KindAccount, snap.AggregateKind)
	require.Equal(t, repo.events[id][3].ID, snap.ID, "a snapshot has the ID of the last event it includes")

	// only 1 event since the snapshot, so there is no new one
	require.NoError(t, es.Update(t.Context(), id, deposit(3)))
	require.Len(t, repo.snaps[id], 1)

	// the aggregate is loaded from the snapshot and the events after it
	repo.afterVersions = nil
	acc, err := es.Retrieve(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, []int{4}, repo.afterVersions)
	require.Equal(t, int64(116), acc.Balance())
	require.Equal(t, "Paulo", acc.Owner())
	require.Equal(t, id, acc.GetID())

	// and it can still be changed
	require.NoError(t, es.Update(t.Context(), id, deposit(4)))
	require.Equal(t, uint32(6), repo.events[id][5].AggregateVersion)
}

func TestAFailedCreateCanBeRetried(t *testing.T) {
	repo := newMemRepo(false)
	es := newAccountStore(t, repo)
	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, acc.Deposit(10))

	repo.saveErr = errors.New("connection lost")
	require.ErrorIs(t, es.Create(t.Context(), acc), repo.saveErr)
	require.Len(t, acc.PendingEvents(), 2, "the events are kept")

	repo.saveErr = nil
	require.NoError(t, es.Create(t.Context(), acc))
	require.Len(t, repo.events[acc.GetID()], 2)
	require.Empty(t, acc.PendingEvents(), "the events are cleared once saved")

	saved, err := es.Retrieve(t.Context(), acc.GetID())
	require.NoError(t, err)
	require.Equal(t, int64(110), saved.Balance())
}

// The events are already saved, so an error would make the caller repeat the change.
func TestAFailedSnapshotDoesNotFailTheSave(t *testing.T) {
	repo := newMemRepo(true)
	repo.snapErr = errors.New("snapshots unavailable")
	var reported []error
	es := newAccountStore(t, repo,
		eventsourcing.EsSnapshotThreshold(2),
		eventsourcing.EsSnapshotErrorHandler(func(_ context.Context, err error) {
			reported = append(reported, err)
		}),
	)

	id := createAccount(t, es)
	require.NoError(t, es.Update(t.Context(), id, deposit(5)))
	require.Len(t, repo.events[id], 3)
	require.Len(t, reported, 2)
	require.ErrorIs(t, reported[0], repo.snapErr)
	require.ErrorContains(t, reported[0], id.String())

	// the next change tries again
	repo.snapErr = nil
	require.NoError(t, es.Update(t.Context(), id, deposit(1)))
	require.Len(t, repo.snaps[id], 1)
	require.Equal(t, uint32(4), repo.snaps[id][0].AggregateVersion)
	require.Len(t, reported, 2)
}

func TestAFailedSnapshotWithoutAHandlerDoesNotFailTheSave(t *testing.T) {
	repo := newMemRepo(true)
	repo.snapErr = errors.New("snapshots unavailable")
	es := newAccountStore(t, repo, eventsourcing.EsSnapshotThreshold(2))

	id := createAccount(t, es)
	require.Len(t, repo.events[id], 2)
}

func TestSnapshotVersionsAndIdempotencyKeys(t *testing.T) {
	storetests.Run(t, newMemRepo(true))
}

func TestAggregateIsLoadedWithoutItsSnapshot(t *testing.T) {
	repo := newMemRepo(true)
	var reported []error
	es := newAccountStore(t, repo,
		eventsourcing.EsSnapshotThreshold(2),
		eventsourcing.EsSnapshotErrorHandler(func(_ context.Context, err error) { reported = append(reported, err) }),
	)
	id := createAccount(t, es)

	repo.loadSnapErr = errors.New("snapshots unavailable")
	acc, err := es.Retrieve(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, int64(110), acc.Balance())
	require.Len(t, reported, 1)
	require.ErrorIs(t, reported[0], repo.loadSnapErr)

	// giving up is not a failure of the snapshot
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = es.Retrieve(ctx, id)
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, reported, 1)
}

func TestSnapshotThresholdNeedsARepositoryWithSnapshots(t *testing.T) {
	_, err := eventsourcing.NewEventStore[*test.Account](newMemRepo(false), test.NewJSONCodec(), eventsourcing.EsSnapshotThreshold(3))
	require.Error(t, err)
}

// A NoOp event is a marker. It has no handler, but it takes a version of the stream.
func TestNoOpEventsAreSkipped(t *testing.T) {
	repo := newMemRepo(false)
	es := newAccountStore(t, repo)
	id := createAccount(t, es)

	repo.events[id] = append(repo.events[id], &eventsourcing.Event[ids.AggID]{
		ID:               eventid.New(),
		AggregateID:      id,
		AggregateVersion: 3,
		AggregateKind:    test.KindAccount,
		Kind:             eventsourcing.KindNoOpEvent,
	})

	acc, err := es.Retrieve(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, int64(110), acc.Balance())

	require.NoError(t, es.Update(t.Context(), id, deposit(5)))
	require.Equal(t, uint32(4), repo.events[id][3].AggregateVersion)
}

func TestAnAggregateOfAnotherTypeIsAnError(t *testing.T) {
	repo := newMemRepo(false)
	id := createAccount(t, newAccountStore(t, repo))

	// the codec builds an Account for the kind of these events, not an AccountV2
	es, err := eventsourcing.NewEventStore[*test.AccountV2](repo, test.NewJSONCodec())
	require.NoError(t, err)

	_, err = es.Retrieve(t.Context(), id)
	require.ErrorContains(t, err, "*test.Account")
}

func TestAnEventOfAnUnknownKindIsAnError(t *testing.T) {
	repo := newMemRepo(false)
	es := newAccountStore(t, repo)
	id := createAccount(t, es)

	repo.events[id][1].Kind = "Mystery"

	_, err := es.Retrieve(t.Context(), id)
	require.ErrorContains(t, err, "Mystery")
}

func TestForget(t *testing.T) {
	repo := newMemRepo(true)
	es := newAccountStore(t, repo, eventsourcing.EsSnapshotThreshold(2))
	id := createAccount(t, es)
	require.NoError(t, es.Update(t.Context(), id, func(a *test.Account) (*test.Account, error) {
		return a, a.UpdateOwner("Paulo Pereira")
	}))
	require.NotEmpty(t, repo.snaps[id])

	err := es.Forget(t.Context(),
		eventsourcing.ForgetRequest[ids.AggID]{AggregateID: id, EventKind: test.KindOwnerUpdated},
		func(k eventsourcing.Kinder) (eventsourcing.Kinder, error) {
			switch v := k.(type) {
			case *test.OwnerUpdated:
				v.Owner = ""
			case *test.Account:
				v.Forget()
			}
			return k, nil
		},
	)
	require.NoError(t, err)

	// the events of the given kind and the snapshots no longer have the owner
	require.NotContains(t, string(repo.events[id][2].Body), "Pereira")
	for _, s := range repo.snaps[id] {
		require.NotContains(t, string(s.Body), "Paulo")
	}
	// the other events are untouched
	require.Contains(t, string(repo.events[id][0].Body), "Paulo")

	acc, err := es.Retrieve(t.Context(), id)
	require.NoError(t, err)
	require.Empty(t, acc.Owner())
	require.Equal(t, int64(110), acc.Balance())
}

func TestForgetStopsOnFailure(t *testing.T) {
	repo := newMemRepo(false)
	es := newAccountStore(t, repo)
	id := createAccount(t, es)

	failure := errors.New("cannot forget")
	err := es.Forget(t.Context(),
		eventsourcing.ForgetRequest[ids.AggID]{AggregateID: id, EventKind: test.KindAccountCreated},
		func(eventsourcing.Kinder) (eventsourcing.Kinder, error) { return nil, failure },
	)
	require.ErrorIs(t, err, failure)
}
