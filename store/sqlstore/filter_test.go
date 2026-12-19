package sqlstore

import (
	"strings"
	"testing"

	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store"
)

func TestBuildFilter(t *testing.T) {
	var q strings.Builder
	filter := store.Filter{AggregateKinds: []eventsourcing.Kind{"account"}}
	filter.Discriminator.Add("region", "west", "east")
	args := buildFilter(&q, " AND ", eventsourcing.Discriminator{"tenant": "acme"}, filter, nil)
	require.Equal(t, " AND (aggregate_kind = ?) AND disc_tenant = ? AND (disc_region = ? OR disc_region = ?)", q.String())
	require.Equal(t, []any{eventsourcing.Kind("account"), "acme", "west", "east"}, args)

	// the same query, for a database with numbered bind variables
	require.Equal(t,
		" AND (aggregate_kind = $1) AND disc_tenant = $2 AND (disc_region = $3 OR disc_region = $4)",
		sqlx.Rebind(sqlx.DOLLAR, q.String()),
	)
}

func TestEmptyFilterSelection(t *testing.T) {
	for _, filter := range []store.Filter{{Splits: 2}, {Discriminator: store.DiscriminatorFilter{{Key: "region"}}}} {
		var q strings.Builder
		buildFilter(&q, " AND ", nil, filter, nil)
		require.Equal(t, " AND 1 = 0", q.String())
	}
}

func TestSplitFilterUsesOneBasedSplitIDs(t *testing.T) {
	var q strings.Builder
	args := buildFilter(&q, " AND ", nil, store.Filter{Splits: 3, SplitIDs: []uint32{2, 3}}, nil)
	require.Equal(t, " AND MOD(aggregate_id_hash, ?) IN (?, ?)", q.String())
	// split 2 holds the aggregates where hash % 3 == 1
	require.Equal(t, []any{uint32(3), uint32(1), uint32(2)}, args)
}

func TestAllSplitsNeedNoCondition(t *testing.T) {
	var q strings.Builder
	args := buildFilter(&q, " AND ", nil, store.Filter{Splits: 2, SplitIDs: []uint32{1, 2}}, nil)
	require.Empty(t, q.String())
	require.Empty(t, args)
}
