package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/util"
)

func TestSplitIDsAreOneBased(t *testing.T) {
	filter := Filter{Splits: 3, SplitIDs: []uint32{1, 3}}
	require.Equal(t, []uint32{0, 2}, filter.SplitRemainders())

	// a feed and a store query must select the same events for the same filter
	for hash := range uint32(30) {
		remainder := hash % filter.Splits
		inQuery := remainder == 0 || remainder == 2
		require.Equal(t, inQuery, filter.AcceptsSplit(hash), "hash %d", hash)
		require.Equal(t, util.CalcPartition(hash, filter.Splits), remainder+1)
	}
}

func TestSplitIDsOutOfRangeSelectNothing(t *testing.T) {
	filter := Filter{Splits: 2, SplitIDs: []uint32{0, 3}}
	require.Empty(t, filter.SplitRemainders())
	require.False(t, filter.AcceptsSplit(0))
	require.False(t, filter.AcceptsSplit(1))
}

func TestNoSplitsAcceptsEverything(t *testing.T) {
	require.True(t, Filter{}.AcceptsSplit(7))
	require.True(t, Filter{Splits: 1}.AcceptsSplit(7))
}

func TestPrefixSubscriptionMatchesTheBareKind(t *testing.T) {
	bus := New[eventsourcing.Kind]()
	var got []eventsourcing.Kind
	bus.Subscribe("Account*", func(_ context.Context, e *eventsourcing.Event[eventsourcing.Kind]) error {
		got = append(got, e.Kind)
		return nil
	})

	err := bus.Publish(t.Context(),
		&eventsourcing.Event[eventsourcing.Kind]{Kind: "Account"},
		&eventsourcing.Event[eventsourcing.Kind]{Kind: "AccountCreated"},
		&eventsourcing.Event[eventsourcing.Kind]{Kind: "Other"},
	)
	require.NoError(t, err)
	require.Equal(t, []eventsourcing.Kind{"Account", "AccountCreated"}, got)
}
