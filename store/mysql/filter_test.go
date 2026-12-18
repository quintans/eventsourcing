package mysql

import (
	"strings"
	"testing"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store"
	"github.com/stretchr/testify/require"
)

func TestBuildFilter(t *testing.T) {
	var q strings.Builder
	filter := store.Filter{AggregateKinds: []eventsourcing.Kind{"account"}}
	filter.Discriminator.Add("region", "west", "east")
	args := buildFilter(&q, " AND ", eventsourcing.Discriminator{"tenant": "acme"}, filter, nil)
	require.Equal(t, " AND (aggregate_kind = ?) AND disc_tenant = ? AND (disc_region = ? OR disc_region = ?)", q.String())
	require.Equal(t, []any{eventsourcing.Kind("account"), "acme", "west", "east"}, args)
}

func TestEmptyFilterSelection(t *testing.T) {
	for _, filter := range []store.Filter{{Splits: 2}, {Discriminator: store.DiscriminatorFilter{{Key: "region"}}}} {
		var q strings.Builder
		buildFilter(&q, " AND ", nil, filter, nil)
		require.Equal(t, " AND 1 = 0", q.String())
	}
}
