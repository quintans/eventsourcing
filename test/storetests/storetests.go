// Package storetests has the tests that every event store repository must pass.
package storetests

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding/jsoncodec"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// account is an aggregate with a version for its snapshots.
type account struct {
	*test.Account
	version uint32
}

func (a *account) SnapshotVersion() uint32 { return a.version }

// codec is the codec of a release of the application.
type codec struct {
	*jsoncodec.Codec[ids.AggID]
	version uint32
	// broken makes the snapshots impossible to decode
	broken bool
}

func (c codec) Encode(v eventsourcing.Kinder) ([]byte, error) {
	if a, ok := v.(*account); ok {
		v = a.Account
	}
	return c.Codec.Encode(v)
}

func (c codec) Decode(data []byte, meta eventsourcing.DecoderMeta[ids.AggID]) (eventsourcing.Kinder, error) {
	k, err := c.Codec.Decode(data, meta)
	if err != nil {
		return nil, err
	}
	if a, ok := k.(*test.Account); ok {
		if c.broken && len(data) > 0 {
			return nil, errors.New("incompatible state")
		}
		return &account{Account: a, version: c.version}, nil
	}
	return k, nil
}

type eventStore = eventsourcing.EventStore[*account, ids.AggID, *ids.AggID]

type fixture struct {
	repo     eventsourcing.EsRepository[ids.AggID]
	failures []error
}

// release returns the event store of a release of the application, that saves a snapshot after every 2 events.
func (f *fixture) release(t *testing.T, version uint32, broken bool) eventStore {
	t.Helper()
	es, err := eventsourcing.NewEventStore[*account](
		f.repo,
		codec{Codec: test.NewJSONCodec(), version: version, broken: broken},
		eventsourcing.EsSnapshotThreshold(2),
		eventsourcing.EsSnapshotErrorHandler(func(_ context.Context, err error) { f.failures = append(f.failures, err) }),
	)
	require.NoError(t, err)
	return es
}

func create(t *testing.T, es eventStore) ids.AggID {
	t.Helper()
	acc, err := test.NewAccount("Paulo", 100)
	require.NoError(t, err)
	require.NoError(t, acc.Deposit(10))
	require.NoError(t, es.Create(t.Context(), &account{Account: acc}))
	return acc.GetID()
}

func deposit(money int64) func(*account) (*account, error) {
	return func(a *account) (*account, error) { return a, a.Deposit(money) }
}

func requireBalance(t *testing.T, es eventStore, id ids.AggID, balance int64) {
	t.Helper()
	acc, err := es.Retrieve(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, balance, acc.Balance())
	require.Equal(t, "Paulo", acc.Owner())
}

// Metadata has the values that are harder to store.
var Metadata = eventsourcing.Metadata{
	"actor":          `José "Zé" 🙂`,
	"correlation_id": "c-1",
	"trace.id":       "a\\b\n",
	"$reason":        "",
}

// Run tests the snapshot versions, the idempotency keys and the metadata. The repository must have snapshots enabled.
func Run(t *testing.T, repo eventsourcing.EsRepository[ids.AggID]) {
	t.Helper()

	t.Run("snapshots of another version are ignored", func(t *testing.T) {
		f := &fixture{repo: repo}
		id := create(t, f.release(t, 0, false))
		snap, err := repo.GetSnapshot(t.Context(), id)
		require.NoError(t, err)
		require.NotEmpty(t, snap.Body)
		require.Zero(t, snap.StateVersion)

		// reading the body of the old snapshot would fail
		es := f.release(t, 7, true)
		requireBalance(t, es, id, 110)
		require.Empty(t, f.failures, "it is not a failure")

		// the next change replaces it, and it is used
		es = f.release(t, 7, false)
		require.NoError(t, es.Update(t.Context(), id, deposit(1)))
		snap, err = repo.GetSnapshot(t.Context(), id)
		require.NoError(t, err)
		require.Equal(t, uint32(7), snap.StateVersion)
		require.Equal(t, uint32(3), snap.AggregateVersion)
		requireBalance(t, es, id, 111)
		require.Empty(t, f.failures)
	})

	t.Run("a snapshot that cannot be read is not needed", func(t *testing.T) {
		f := &fixture{repo: repo}
		id := create(t, f.release(t, 0, false))

		es := f.release(t, 0, true)
		requireBalance(t, es, id, 110)
		require.Len(t, f.failures, 1)
		require.ErrorContains(t, f.failures[0], "incompatible state")
		require.NoError(t, es.Update(t.Context(), id, deposit(1)))
		requireBalance(t, es, id, 111)
	})

	t.Run("forget deletes the snapshots that cannot be read", func(t *testing.T) {
		f := &fixture{repo: repo}
		id := create(t, f.release(t, 0, false))

		es := f.release(t, 1, true)
		err := es.Forget(t.Context(),
			eventsourcing.ForgetRequest[ids.AggID]{AggregateID: id, EventKind: test.KindAccountCreated},
			func(k eventsourcing.Kinder) (eventsourcing.Kinder, error) {
				k.(*test.AccountCreated).Owner = ""
				return k, nil
			},
		)
		require.NoError(t, err)
		snap, err := repo.GetSnapshot(t.Context(), id)
		require.NoError(t, err)
		require.Empty(t, snap.Body)
		acc, err := es.Retrieve(t.Context(), id)
		require.NoError(t, err)
		require.Empty(t, acc.Owner())
	})

	t.Run("a change with a key is applied once", func(t *testing.T) {
		es := (&fixture{repo: repo}).release(t, 0, false)
		id, other := create(t, es), create(t, es)
		key := eventsourcing.WithIdempotencyKey

		calls := 0
		twoDeposits := func(a *account) (*account, error) {
			calls++
			if err := a.Deposit(1); err != nil {
				return nil, err
			}
			return a, a.Deposit(1)
		}
		for range 3 {
			require.NoError(t, es.Update(t.Context(), id, twoDeposits, key("shipping/1")))
		}
		require.Equal(t, 1, calls)
		requireBalance(t, es, id, 112)

		// the keys are exact
		for _, k := range []string{"Shipping/1", "shipping/1 ", strings.Repeat("k", eventsourcing.MaxIdempotencyKeySize)} {
			require.NoError(t, es.Update(t.Context(), id, deposit(1), key(k)))
		}
		requireBalance(t, es, id, 115)

		// they belong to the aggregate
		require.NoError(t, es.Update(t.Context(), other, deposit(1), key("shipping/1")))
		requireBalance(t, es, other, 111)

		// and are optional
		require.NoError(t, es.Update(t.Context(), id, deposit(1)))
		require.NoError(t, es.Update(t.Context(), id, deposit(1)))
		requireBalance(t, es, id, 117)
	})

	t.Run("a key is only saved with events", func(t *testing.T) {
		es := (&fixture{repo: repo}).release(t, 0, false)
		id := create(t, es)
		key := eventsourcing.WithIdempotencyKey("k")

		failure := errors.New("refused")
		require.ErrorIs(t, es.Update(t.Context(), id, func(a *account) (*account, error) { return nil, failure }, key), failure)
		require.NoError(t, es.Update(t.Context(), id, func(a *account) (*account, error) { return a, nil }, key))
		require.NoError(t, es.Update(t.Context(), id, deposit(1), key))
		requireBalance(t, es, id, 111)
	})

	t.Run("a key saved in the meantime is a conflict", func(t *testing.T) {
		es := (&fixture{repo: repo}).release(t, 0, false)
		id := create(t, es)
		key := eventsourcing.WithIdempotencyKey("k")

		err := es.Update(t.Context(), id, func(a *account) (*account, error) {
			require.NoError(t, es.Update(t.Context(), id, deposit(1), key))
			return a, a.Deposit(1)
		}, key)
		require.ErrorIs(t, err, eventsourcing.ErrConcurrentModification)
		require.NoError(t, es.Update(t.Context(), id, deposit(1), key))
		requireBalance(t, es, id, 111)
	})

	t.Run("simultaneous changes with the same key", func(t *testing.T) {
		es := (&fixture{repo: repo}).release(t, 0, false)
		id := create(t, es)

		var wg sync.WaitGroup
		errs := make([]error, 8)
		for i := range errs {
			wg.Go(func() {
				for range 50 {
					errs[i] = es.Update(t.Context(), id, deposit(1), eventsourcing.WithIdempotencyKey("k"))
					if !errors.Is(errs[i], eventsourcing.ErrConcurrentModification) {
						return
					}
				}
			})
		}
		wg.Wait()
		for _, err := range errs {
			require.NoError(t, err)
		}
		requireBalance(t, es, id, 111)
	})

	t.Run("metadata is saved in all the events of a change", func(t *testing.T) {
		es := (&fixture{repo: repo}).release(t, 0, false)
		acc, err := test.NewAccount("Paulo", 100)
		require.NoError(t, err)
		require.NoError(t, acc.Deposit(10))
		require.NoError(t, es.Create(eventsourcing.SetCtxMetadata(t.Context(), Metadata), &account{Account: acc}))
		id := acc.GetID()
		require.NoError(t, es.Update(t.Context(), id, deposit(1)))
		other := eventsourcing.Metadata{"actor": "u-2"}
		require.NoError(t, es.Update(eventsourcing.SetCtxMetadata(t.Context(), other), id, deposit(1)))

		requireMetadata(t, repo, id, Metadata, Metadata, nil, other)
		requireBalance(t, es, id, 112)
	})

	t.Run("invalid keys", func(t *testing.T) {
		es := (&fixture{repo: repo}).release(t, 0, false)
		id := create(t, es)
		for _, k := range []string{"", "  ", strings.Repeat("k", eventsourcing.MaxIdempotencyKeySize+1)} {
			err := es.Update(t.Context(), id, deposit(1), eventsourcing.WithIdempotencyKey(k))
			require.ErrorIs(t, err, eventsourcing.ErrInvalidIdempotencyKey)
		}
		err := es.Update(t.Context(), ids.New(), deposit(1), eventsourcing.WithIdempotencyKey("k"))
		require.ErrorIs(t, err, eventsourcing.ErrUnknownAggregateID)
		requireBalance(t, es, id, 110)
	})
}

// RunMigration tests that the metadata is kept by a migration.
func RunMigration(t *testing.T, repo eventsourcing.EsRepository[ids.AggID]) {
	t.Helper()

	es := (&fixture{repo: repo}).release(t, 0, false)
	id := create(t, es)
	require.NoError(t, es.Update(eventsourcing.SetCtxMetadata(t.Context(), Metadata), id, func(a *account) (*account, error) {
		return a, a.UpdateOwner("Pereira")
	}))

	err := repo.MigrateInPlaceCopyReplace(t.Context(), 1, 0, nil, nil,
		func(events []*eventsourcing.Event[ids.AggID]) ([]*eventsourcing.EventMigration, error) {
			var out []*eventsourcing.EventMigration
			for _, e := range events {
				m := eventsourcing.DefaultEventMigration(e)
				if m.Kind == test.KindOwnerUpdated {
					m.Kind = "OwnerRenamed"
				}
				out = append(out, m)
			}
			return out, nil
		},
		test.KindAccount, test.KindAccount, test.KindOwnerUpdated,
	)
	require.NoError(t, err)
	requireMetadata(t, repo, id, nil, nil, Metadata)
}

func requireMetadata(t *testing.T, repo eventsourcing.EsRepository[ids.AggID], id ids.AggID, want ...eventsourcing.Metadata) {
	t.Helper()
	events, err := repo.GetAggregateEvents(t.Context(), id, -1)
	require.NoError(t, err)
	var got []eventsourcing.Metadata
	for _, e := range events {
		got = append(got, e.Metadata)
	}
	require.Equal(t, want, got)
}

// RunUpgrade tests a store created by an older release. The function downgrade removes from the database
// what the older release did not have, and open opens the repository.
func RunUpgrade(t *testing.T, open func() eventsourcing.EsRepository[ids.AggID], downgrade func()) {
	t.Helper()

	f := &fixture{repo: open()}
	id := create(t, f.release(t, 0, false))
	downgrade()

	// several instances start at the same time
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() { open() })
	}
	wg.Wait()

	// the old snapshot is still used
	f.repo = open()
	requireBalance(t, f.release(t, 0, true), id, 110)
	require.Len(t, f.failures, 1, "it should have tried to read the snapshot")
	Run(t, f.repo)
}
