//go:build mysql

package mysql

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// deadlockFixture has a transaction handler that changes the same two rows in the opposite order for each aggregate.
// The first two transactions wait for each other between the changes, which always ends in a deadlock.
type deadlockFixture struct {
	repo   *mysql.EsRepository[ids.AggID, *ids.AggID]
	es     eventsourcing.EventStore[*test.Account, ids.AggID, *ids.AggID]
	totals string

	mu       sync.Mutex
	attempts int
	order    map[ids.AggID]int
	both     sync.WaitGroup
}

func newDeadlockFixture(t *testing.T, hideError bool) *deadlockFixture {
	t.Helper()

	f := &deadlockFixture{totals: test.RandStr("totals"), order: map[ids.AggID]int{}}
	f.both.Add(2)
	db := connect(t, dbConfig)
	db.MustExec(fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, total INTEGER NOT NULL)", f.totals))
	db.MustExec(fmt.Sprintf("INSERT INTO %s (id, total) VALUES (0, 0), (1, 0)", f.totals))

	var err error
	f.repo, err = mysql.NewStoreWithURL(
		dbConfig.URL(),
		mysql.WithEventsTable[ids.AggID](test.RandStr("events")),
		mysql.WithTxHandler(func(c *store.InTxHandlerContext[ids.AggID]) error {
			err := f.handle(c)
			if hideError {
				return nil
			}
			return err
		}),
	)
	require.NoError(t, err)
	f.es, err = eventsourcing.NewEventStore[*test.Account](f.repo, test.NewJSONCodec())
	require.NoError(t, err)
	return f
}

func (f *deadlockFixture) handle(c *store.InTxHandlerContext[ids.AggID]) error {
	f.mu.Lock()
	f.attempts++
	first := f.attempts <= 2
	row, ok := f.order[c.Event().AggregateID]
	if !ok {
		row = len(f.order)
		f.order[c.Event().AggregateID] = row
	}
	f.mu.Unlock()

	tx := store.TxFromContext(c.Context())
	query := tx.Rebind(fmt.Sprintf("UPDATE %s SET total = total + 1 WHERE id = ?", f.totals))
	if _, err := tx.ExecContext(c.Context(), query, row); err != nil {
		return err
	}
	if first {
		f.both.Done()
		f.both.Wait()
	}
	_, err := tx.ExecContext(c.Context(), query, 1-row)
	return err
}

// save creates two accounts at the same time.
func (f *deadlockFixture) save(t *testing.T, create func(*test.Account) error) []error {
	t.Helper()
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range errs {
		acc, err := test.NewAccount("Paulo", 100)
		require.NoError(t, err)
		wg.Go(func() { errs[i] = create(acc) })
	}
	wg.Wait()
	return errs
}

func (f *deadlockFixture) requireSaved(t *testing.T, n int) {
	t.Helper()
	events, err := f.repo.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, store.Filter{})
	require.NoError(t, err)
	require.Len(t, events, n)
	var totals []int
	require.NoError(t, f.repo.Session(t.Context()).SelectContext(t.Context(), &totals, fmt.Sprintf("SELECT total FROM %s ORDER BY id", f.totals)))
	require.Equal(t, []int{n, n}, totals)
}

// The one that is ended by the database is executed again.
func TestSaveIsRepeatedAfterADeadlock(t *testing.T) {
	t.Parallel()
	f := newDeadlockFixture(t, false)

	errs := f.save(t, func(acc *test.Account) error { return f.es.Create(t.Context(), acc) })
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.GreaterOrEqual(t, f.attempts, 3)
	f.requireSaved(t, 2)
}

// Only who started the transaction can repeat all that is in it.
func TestSaveInTheTransactionOfTheCallerIsNotRepeatedAfterADeadlock(t *testing.T) {
	t.Parallel()
	f := newDeadlockFixture(t, false)

	errs := f.save(t, func(acc *test.Account) error {
		return f.repo.TxRunner()(t.Context(), func(ctx context.Context) error { return f.es.Create(ctx, acc) })
	})
	require.True(t, (errs[0] == nil) != (errs[1] == nil), "%v", errs)
	require.Equal(t, 2, f.attempts)
	f.requireSaved(t, 1)
}

// The server rolls back the transaction and accepts the next statements, including the commit.
// If a handler hides the error, the event would be lost without anyone knowing.
func TestDeadlockHiddenByATransactionHandler(t *testing.T) {
	t.Parallel()
	f := newDeadlockFixture(t, true)

	errs := f.save(t, func(acc *test.Account) error { return f.es.Create(t.Context(), acc) })
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.GreaterOrEqual(t, f.attempts, 3)
	f.requireSaved(t, 2)
}

// A context that ends stops the repetitions.
func TestSaveStopsWithTheContext(t *testing.T) {
	t.Parallel()
	f := newDeadlockFixture(t, false)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	// keeps a row locked for longer than that
	err := f.repo.TxRunner()(t.Context(), func(txCtx context.Context) error {
		_, err := store.TxFromContext(txCtx).ExecContext(txCtx, fmt.Sprintf("UPDATE %s SET total = 0", f.totals))
		require.NoError(t, err)

		acc, err := test.NewAccount("Paulo", 100)
		require.NoError(t, err)
		start := time.Now()
		require.Error(t, f.es.Create(ctx, acc))
		require.Less(t, time.Since(start), 3*time.Second)
		return nil
	})
	require.NoError(t, err)
	f.requireSaved(t, 0)
}
