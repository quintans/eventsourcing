// Package storetests has the tests that every event store repository must pass.
package storetests

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding/jsoncodec"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util"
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

	t.Run("the IDs of an aggregate are in the order of its versions", func(t *testing.T) {
		es := (&fixture{repo: repo}).release(t, 0, false)
		id := create(t, es)
		saveAhead(t, repo, id, 2)
		require.NoError(t, es.Update(t.Context(), id, deposit(1))) // with a snapshot
		require.NoError(t, es.Update(t.Context(), id, deposit(1)))
		requireOrderedIDs(t, repo, id, 5)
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

	saveAhead(t, repo, id, 3)
	var lastID eventid.EventID

	err := repo.MigrateInPlaceCopyReplace(t.Context(), 1, 0, nil, nil,
		func(events []*eventsourcing.Event[ids.AggID]) ([]*eventsourcing.EventMigration, error) {
			lastID = events[len(events)-1].ID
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
	requireMetadata(t, repo, id, nil, nil, Metadata, nil)

	// the replaced events are not returned, but the new ones come after them
	events, err := repo.GetAggregateEvents(t.Context(), id, -1)
	require.NoError(t, err)
	require.Positive(t, events[0].ID.Compare(lastID))
}

// saveAhead saves an event from an instance with its clock ahead, whose ID is later than the current time.
func saveAhead(t *testing.T, repo eventsourcing.EsRepository[ids.AggID], id ids.AggID, version uint32) {
	t.Helper()
	body, err := test.NewJSONCodec().Encode(&test.MoneyDeposited{Money: 1})
	require.NoError(t, err)
	_, _, err = repo.SaveEvent(t.Context(), &eventsourcing.EventRecord[ids.AggID]{
		AggregateID:   id,
		Version:       version,
		AggregateKind: test.KindAccount,
		CreatedAt:     time.Now(),
		Details: []eventsourcing.EventRecordDetail{
			{ID: eventid.NewWithTime(time.Now().Add(time.Minute)), Kind: test.KindMoneyDeposited, Body: body},
		},
	})
	require.NoError(t, err)
}

func requireOrderedIDs(t *testing.T, repo eventsourcing.EsRepository[ids.AggID], id ids.AggID, size int) {
	t.Helper()
	events, err := repo.GetAggregateEvents(t.Context(), id, -1)
	require.NoError(t, err)
	require.Len(t, events, size)
	for i := 1; i < len(events); i++ {
		require.Positive(t, events[i].ID.Compare(events[i-1].ID), "version %d", events[i].AggregateVersion)
	}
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

// TenantKey is the discriminator key that the repository given to RunFilters must have declared.
const TenantKey = "tenant"

func withTenant(ctx context.Context, tenant string) context.Context {
	return eventsourcing.SetCtxDiscriminator(ctx, eventsourcing.Discriminator{TenantKey: tenant})
}

// future is an ID after every event saved by a test.
func future() eventid.EventID {
	return eventid.NewWithTime(time.Now().Add(time.Hour))
}

func eventIDs(events []*eventsourcing.Event[ids.AggID]) []string {
	out := make([]string, len(events))
	for k, e := range events {
		out[k] = e.ID.String()
	}
	return out
}

// Repository is a repository that can also replay its events.
type Repository interface {
	eventsourcing.EsRepository[ids.AggID]
	projection.EventsRepository[ids.AggID]
}

// RunFilters tests the selection of events. The repository must be empty.
func RunFilters(t *testing.T, r Repository) {
	t.Helper()

	ctx := t.Context()
	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)
	esV2, err := eventsourcing.NewEventStore[*test.AccountV2](r, test.NewJSONCodecWithUpcaster())
	require.NoError(t, err)

	// 8 accounts with 2 events each, for two tenants
	byTenant := map[string]int{}
	for i := range 8 {
		tenant := []string{"acme", "globex"}[i%2]
		acc, err := test.NewAccount("Paulo", 100)
		require.NoError(t, err)
		require.NoError(t, acc.Deposit(int64(i)))
		require.NoError(t, es.Create(withTenant(ctx, tenant), acc))
		byTenant[tenant] += 2
	}
	// and one aggregate of another kind
	name, err := test.NewName("Paulo", "Pereira")
	require.NoError(t, err)
	v2, err := test.NewAccountV2(name, 100)
	require.NoError(t, err)
	require.NoError(t, esV2.Create(withTenant(ctx, "acme"), v2))
	byTenant["acme"]++
	const total = 17

	get := func(after, until eventid.EventID, limit int, filter store.Filter) []*eventsourcing.Event[ids.AggID] {
		t.Helper()
		events, err := r.GetEvents(ctx, after, until, limit, filter)
		require.NoError(t, err)
		return events
	}

	all := get(eventid.Zero, future(), 0, store.Filter{})
	require.Len(t, all, total)
	for k := 1; k < len(all); k++ {
		require.Negative(t, all[k-1].ID.Compare(all[k].ID), "events must come ordered by ID")
	}
	for _, e := range all {
		require.Equal(t, uint32(util.HashToInt(e.AggregateID.String())), e.AggregateIDHash)
	}

	t.Run("range and limit", func(t *testing.T) {
		// after is exclusive, until is inclusive
		page := get(all[2].ID, all[6].ID, 0, store.Filter{})
		require.Equal(t, eventIDs(all[3:7]), eventIDs(page))

		page = get(eventid.Zero, future(), 5, store.Filter{})
		require.Equal(t, eventIDs(all[:5]), eventIDs(page))

		require.Empty(t, get(all[total-1].ID, future(), 0, store.Filter{}))
	})

	t.Run("aggregate kinds", func(t *testing.T) {
		require.Len(t, get(eventid.Zero, future(), 0, store.Filter{AggregateKinds: []eventsourcing.Kind{test.KindAccount}}), total-1)
		require.Len(t, get(eventid.Zero, future(), 0, store.Filter{AggregateKinds: []eventsourcing.Kind{test.KindAccountV2}}), 1)
		require.Len(t, get(eventid.Zero, future(), 0, store.Filter{AggregateKinds: []eventsourcing.Kind{test.KindAccount, test.KindAccountV2}}), total)
		require.Empty(t, get(eventid.Zero, future(), 0, store.Filter{AggregateKinds: []eventsourcing.Kind{"Other"}}))
	})

	t.Run("discriminators", func(t *testing.T) {
		filter := store.Filter{}
		filter.Discriminator.Add(TenantKey, "acme")
		require.Len(t, get(eventid.Zero, future(), 0, filter), byTenant["acme"])

		filter.Discriminator.Add(TenantKey, "globex")
		require.Len(t, get(eventid.Zero, future(), 0, filter), total)

		// the discriminator of the context narrows what is returned, and the events carry it
		events, err := r.GetEvents(withTenant(ctx, "globex"), eventid.Zero, future(), 0, store.Filter{})
		require.NoError(t, err)
		require.Len(t, events, byTenant["globex"])
		for _, e := range events {
			require.Equal(t, eventsourcing.Discriminator{TenantKey: "globex"}, e.Discriminator)
		}
	})

	t.Run("splits", func(t *testing.T) {
		const splits = 3
		seen := map[string]bool{}
		for split := uint32(1); split <= splits; split++ {
			events := get(eventid.Zero, future(), 0, store.Filter{Splits: splits, SplitIDs: []uint32{split}})
			for _, e := range events {
				require.Equal(t, split, util.CalcPartition(e.AggregateIDHash, splits), "event in the wrong split")
				require.False(t, seen[e.ID.String()], "event in two splits")
				seen[e.ID.String()] = true
			}
		}
		require.Len(t, seen, total, "the splits together must have every event")

		// several splits, all the splits, and none
		two := get(eventid.Zero, future(), 0, store.Filter{Splits: splits, SplitIDs: []uint32{1, 3}})
		for _, e := range two {
			require.NotEqual(t, uint32(2), util.CalcPartition(e.AggregateIDHash, splits))
		}
		require.Len(t, get(eventid.Zero, future(), 0, store.Filter{Splits: splits, SplitIDs: []uint32{1, 2, 3}}), total)
		require.Empty(t, get(eventid.Zero, future(), 0, store.Filter{Splits: splits}))
	})

	t.Run("aggregates keep their discriminator", func(t *testing.T) {
		// an aggregate is only found with the discriminator it was saved with
		filter := store.Filter{AggregateKinds: []eventsourcing.Kind{test.KindAccount}}
		filter.Discriminator.Add(TenantKey, "acme")
		first := get(eventid.Zero, future(), 1, filter)[0]
		_, err := es.Retrieve(withTenant(ctx, "acme"), first.AggregateID)
		require.NoError(t, err)
		_, err = es.Retrieve(withTenant(ctx, "globex"), first.AggregateID)
		require.ErrorIs(t, err, eventsourcing.ErrUnknownAggregateID)
	})
}

// RunMigrationDiscriminators tests that a migration keeps the discriminators of the events.
// The repository must be empty, have snapshots enabled and TenantKey declared.
func RunMigrationDiscriminators(t *testing.T, r Repository) {
	t.Helper()

	es, err := eventsourcing.NewEventStore[*test.Account](r, test.NewJSONCodec())
	require.NoError(t, err)
	codec := test.NewJSONCodecWithUpcaster()
	esV2, err := eventsourcing.NewEventStore[*test.AccountV2](r, codec)
	require.NoError(t, err)

	create := func(ctx context.Context) ids.AggID {
		t.Helper()
		acc, err := test.NewAccount("Paulo Pereira", 100)
		require.NoError(t, err)
		require.NoError(t, acc.Deposit(10))
		require.NoError(t, es.Create(ctx, acc))
		return acc.GetID()
	}
	// change is called with every event, to change what replaces it
	migrate := func(ctx context.Context, change func(*eventsourcing.EventMigration)) {
		t.Helper()
		err := esV2.MigrateInPlaceCopyReplace(ctx, 1, 2,
			func(events []*eventsourcing.Event[ids.AggID]) ([]*eventsourcing.EventMigration, error) {
				var out []*eventsourcing.EventMigration
				for _, e := range events {
					m := eventsourcing.DefaultEventMigration(e)
					if e.Kind == test.KindAccountCreated {
						var err error
						m, err = test.MigrateAccountCreated(e, codec)
						if err != nil {
							return nil, err
						}
					}
					change(m)
					out = append(out, m)
				}
				return out, nil
			},
			test.KindAccountV2, test.KindAccount, []eventsourcing.Kind{test.KindAccountCreated},
		)
		require.NoError(t, err)
	}
	requireDiscriminator := func(id ids.AggID, want eventsourcing.Discriminator) {
		t.Helper()
		events, err := r.GetAggregateEvents(t.Context(), id, -1)
		require.NoError(t, err)
		require.Len(t, events, 2)
		for _, e := range events {
			require.True(t, e.Migrated)
			require.Equal(t, want, e.Discriminator)
		}

		ctx := eventsourcing.SetCtxDiscriminator(t.Context(), want)
		snap, err := r.GetSnapshot(ctx, id)
		require.NoError(t, err)
		require.NotEmpty(t, snap.Body, "the snapshot must be found with the same discriminator")
		acc, err := esV2.Retrieve(ctx, id)
		require.NoError(t, err)
		require.Equal(t, int64(110), acc.Balance())
	}
	keep := func(*eventsourcing.EventMigration) {}

	t.Run("a migration keeps the discriminators", func(t *testing.T) {
		acme, globex := create(withTenant(t.Context(), "acme")), create(withTenant(t.Context(), "globex"))
		none := create(t.Context())

		// the one in the context is of who runs the migration
		migrate(withTenant(t.Context(), "admin"), keep)

		requireDiscriminator(acme, eventsourcing.Discriminator{TenantKey: "acme"})
		requireDiscriminator(globex, eventsourcing.Discriminator{TenantKey: "globex"})
		requireDiscriminator(none, eventsourcing.Discriminator{})
		_, err := esV2.Retrieve(withTenant(t.Context(), "globex"), acme)
		require.ErrorIs(t, err, eventsourcing.ErrUnknownAggregateID)

		// they are also selected in a replay
		filter := store.Filter{}
		filter.Discriminator.Add(TenantKey, "acme")
		events, err := r.GetEvents(t.Context(), eventid.Zero, future(), 0, filter)
		require.NoError(t, err)
		require.Len(t, events, 2)
	})

	t.Run("a migration can change the discriminators", func(t *testing.T) {
		id := create(withTenant(t.Context(), "old"))
		migrate(t.Context(), func(m *eventsourcing.EventMigration) {
			m.Discriminator = eventsourcing.Discriminator{TenantKey: "new"}
		})
		requireDiscriminator(id, eventsourcing.Discriminator{TenantKey: "new"})
	})

	t.Run("without a discriminator it uses the one of the context", func(t *testing.T) {
		id := create(t.Context())
		migrate(withTenant(t.Context(), "acme"), func(m *eventsourcing.EventMigration) { m.Discriminator = nil })
		requireDiscriminator(id, eventsourcing.Discriminator{TenantKey: "acme"})
	})
}
