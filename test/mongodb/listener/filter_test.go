//go:build mongo

package listener

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/quintans/eventsourcing/store/mongodb"
	"github.com/quintans/eventsourcing/test"
	tmg "github.com/quintans/eventsourcing/test/mongodb"
	"github.com/quintans/eventsourcing/test/storetests"
	"github.com/quintans/eventsourcing/util"
	"github.com/quintans/eventsourcing/util/ids"
)

// A feed with a filter delivers the same events that the event store returns for that filter.
func TestFeedWithFilter(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	filter := store.Filter{
		AggregateKinds: []eventsourcing.Kind{test.KindAccount},
		Splits:         2,
		SplitIDs:       []uint32{2},
	}
	filter.Discriminator.Add("tenant", "acme")
	data := test.NewMockSinkData[ids.AggID]()
	feedErr := make(chan error, 1)

	eventsCollection := test.RandStr(tmg.CollEvents)
	repository, err := mongodb.NewStoreWithURI(
		context.Background(),
		dbConfig.URL(),
		dbConfig.Database,
		mongodb.WithEventsCollection[ids.AggID](eventsCollection),
		mongodb.WithSnapshotsCollection[ids.AggID](""),
		mongodb.WithDiscriminatorKeys[ids.AggID]("tenant"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { repository.Close(context.Background()) })

	feed, err := mongodb.NewFeed(
		logger,
		dbConfig.URL(),
		dbConfig.Database,
		test.NewMockSink(data, 1, 1, 1),
		mongodb.WithFeedEventsCollection[ids.AggID](eventsCollection),
		mongodb.WithFilter[ids.AggID](&filter),
	)
	require.NoError(t, err)
	go func() { feedErr <- feed.Run(ctx) }()

	es, err := eventsourcing.NewEventStore[*test.Account](repository, test.NewJSONCodec())
	require.NoError(t, err)
	esV2, err := eventsourcing.NewEventStore[*test.AccountV2](repository, test.NewJSONCodecWithUpcaster())
	require.NoError(t, err)

	ctxMeta := eventsourcing.SetCtxMetadata(ctx, storetests.Metadata)
	// 12 accounts with 2 events each, for two tenants, and an aggregate of another kind
	for i := range 12 {
		// both tenants have accounts in both splits
		acc, err := test.NewAccountInSplit("Paulo", 100, uint32(i/2%2)+1, 2)
		require.NoError(t, err)
		require.NoError(t, acc.Deposit(int64(i)))
		tenant := []string{"acme", "globex"}[i%2]
		require.NoError(t, es.Create(eventsourcing.SetCtxDiscriminator(ctxMeta, eventsourcing.Discriminator{"tenant": tenant}), acc))
	}
	name, err := test.NewName("Paulo", "Pereira")
	require.NoError(t, err)
	v2, err := test.NewAccountV2(name, 100)
	require.NoError(t, err)
	require.NoError(t, esV2.Create(eventsourcing.SetCtxDiscriminator(ctx, eventsourcing.Discriminator{"tenant": "acme"}), v2))

	// what the event store returns for the filter is what the feed must deliver
	expected, err := repository.GetEvents(ctx, eventid.Zero, eventid.NewWithTime(time.Now().Add(time.Hour)), 0, filter)
	require.NoError(t, err)
	require.NotEmpty(t, expected, "the filter should select something")
	require.Less(t, len(expected), 25, "the filter should leave something out")
	for _, e := range expected {
		require.Equal(t, test.KindAccount, e.AggregateKind)
		require.Equal(t, "acme", e.Discriminator["tenant"])
		require.Equal(t, uint32(2), util.CalcPartition(e.AggregateIDHash, 2))
	}

	delivered := func() []string {
		var out []string
		for _, m := range data.GetEvents() {
			out = append(out, m.ID.String())
		}
		return out
	}
	require.Eventually(t, func() bool { return len(delivered()) >= len(expected) }, 20*time.Second, 50*time.Millisecond)
	// gives time for an event that should be left out to be delivered by mistake
	time.Sleep(time.Second)

	var want []string
	for _, e := range expected {
		want = append(want, e.ID.String())
	}
	require.Equal(t, want, delivered())
	for _, m := range data.GetEvents() {
		require.Equal(t, "acme", m.Discriminator["tenant"], "the delivered events carry their discriminator")
		require.Equal(t, storetests.Metadata, m.Metadata)
	}

	cancel()
	require.ErrorIs(t, <-feedErr, context.Canceled)
}
