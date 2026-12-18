package mongodb

import (
	"testing"

	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
)

func TestReplayQuery(t *testing.T) {
	after, until := eventid.New(), eventid.New()
	filter, opts := replayQuery(after, until, 5, nil, store.Filter{})
	require.Len(t, filter, 2)
	require.Equal(t, bson.E{Key: "_id", Value: bson.D{{Key: "$gt", Value: after.String()}, {Key: "$lte", Value: until.String()}}}, filter[0])
	require.NotNil(t, opts.Limit)
	require.Equal(t, int64(5), *opts.Limit)
	_, opts = replayQuery(after, until, 0, nil, store.Filter{})
	require.Nil(t, opts.Limit)
}
