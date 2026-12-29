//go:build pg

package pg

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/examples/transfer"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/postgresql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

// The deadlines of the example are saved with the events, and what expires belongs to the same tenant and request.
func TestTransferDeadlines(t *testing.T) {
	t.Parallel()

	deadlines, err := transfer.NewSQLDeadlines(t.Context(), connect(t, dbConfig), test.RandStr("deadlines"))
	require.NoError(t, err)
	repo, err := postgresql.NewStoreWithURL(
		dbConfig.URL(),
		postgresql.WithEventsTable[ids.AggID](test.RandStr("events")),
		postgresql.WithDiscriminatorKeys[ids.AggID](tenantKey),
		postgresql.WithTxHandler(transfer.DeadlineHandler(deadlines, time.Hour)),
	)
	require.NoError(t, err)
	accounts, err := eventsourcing.NewEventStore[*transfer.Account](repo, transfer.NewCodec())
	require.NoError(t, err)
	process, err := transfer.NewProcess(repo)
	require.NoError(t, err)

	ctx := eventsourcing.SetCtxMetadata(withTenant(t.Context(), "acme"), eventsourcing.Metadata{"correlation_id": "request-1"})
	from, err := transfer.OpenAccount(100)
	require.NoError(t, err)
	to, err := transfer.OpenAccount(0)
	require.NoError(t, err)
	require.NoError(t, accounts.Create(ctx, from))
	require.NoError(t, accounts.Create(ctx, to))

	overdue := func(after time.Duration) []transfer.Deadline {
		t.Helper()
		got, err := deadlines.Overdue(t.Context(), time.Now().Add(after))
		require.NoError(t, err)
		return got
	}

	// without the event there is no deadline
	failure := errors.New("something else failed")
	err = repo.TxRunner()(ctx, func(ctx context.Context) error {
		_, err := process.Request(ctx, from.GetID(), to.GetID(), 10)
		require.NoError(t, err)
		return failure
	})
	require.ErrorIs(t, err, failure)
	require.Empty(t, overdue(2*time.Hour))

	id, err := process.Request(ctx, from.GetID(), to.GetID(), 10)
	require.NoError(t, err)
	require.Empty(t, overdue(59*time.Minute))
	require.Len(t, overdue(2*time.Hour), 1)
	require.Equal(t, id, overdue(2 * time.Hour)[0].TransferID)

	for range 2 {
		require.NoError(t, process.ExpireOverdue(t.Context(), deadlines, time.Now().Add(2*time.Hour)))
	}
	events, err := repo.GetEvents(t.Context(), eventid.Zero, eventid.Max, 0, store.Filter{})
	require.NoError(t, err)
	require.Len(t, events, 4)
	requested, refused := events[2], events[3]
	require.Equal(t, eventsourcing.Kind("DebitRefused"), refused.Kind)
	require.Equal(t, from.GetID(), refused.AggregateID)
	require.Equal(t, eventsourcing.Discriminator{tenantKey: "acme"}, refused.Discriminator)
	require.Equal(t, eventsourcing.Metadata{"correlation_id": "request-1", "causation_id": requested.ID.String()}, refused.Metadata)
}
