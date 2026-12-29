//go:build mysql

package mysql

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store/mysql"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

type slot struct {
	low  uint32
	high uint32
}

func TestListener(t *testing.T) {
	t.Parallel()

	testcases := []struct {
		name           string
		partitionSlots []slot
	}{
		{
			name: "no_partition",
			partitionSlots: []slot{
				{
					low:  1,
					high: 1,
				},
			},
		},
		{
			name: "two_single_partitions",
			partitionSlots: []slot{
				{
					low:  1,
					high: 1,
				},
				{
					low:  2,
					high: 2,
				},
			},
		},
		{
			name: "two_double_partitions",
			partitionSlots: []slot{
				{
					low:  1,
					high: 2,
				},
				{
					low:  3,
					high: 4,
				},
			},
		},
	}

	for _, tt := range testcases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eventsTable := test.RandStr("events")
			snapshotsTable := test.RandStr("snapshots")
			repository, err := mysql.NewStoreWithURL[ids.AggID](
				dbConfig.URL(),
				mysql.WithEventsTable[ids.AggID](eventsTable),
				mysql.WithSnapshotsTable[ids.AggID](snapshotsTable),
			)
			require.NoError(t, err)

			es, err := eventsourcing.NewEventStore[*test.Account](repository, test.NewJSONCodec(), esOptions)
			require.NoError(t, err)

			cfg := mysql.DBConfig{
				Host:     dbConfig.Host,
				Port:     dbConfig.Port,
				Database: dbConfig.Database,
				Username: dbConfig.Username,
				Password: dbConfig.Password,
			}

			data := test.NewMockSinkData[ids.AggID]()
			ctx, cancel := context.WithCancel(context.Background())
			errs := feeding(ctx, cfg, tt.partitionSlots, data, eventsTable)

			// Gives time for the feeds to be reading the binlog. An event that is being saved when a new feed starts
			// is forwarded again if the feed restarts before there is a newer one.
			time.Sleep(2 * time.Second)

			acc, err := test.NewAccount("Paulo", 100)
			require.NoError(t, err)
			acc.Deposit(10)
			acc.Deposit(20)
			err = es.Create(ctx, acc)
			require.NoError(t, err)

			time.Sleep(5 * time.Second)
			cancel()
			for i := 0; i < len(tt.partitionSlots); i++ {
				require.NoError(t, <-errs, "Error feeding #1: %d", i)
			}

			events := data.GetEvents()
			require.Equal(t, 3, len(events), "event size")
			assert.Equal(t, "AccountCreated", events[0].Kind.String())
			assert.Equal(t, "MoneyDeposited", events[1].Kind.String())
			assert.Equal(t, "MoneyDeposited", events[2].Kind.String())

			ctx, cancel = context.WithCancel(context.Background())

			acc, err = test.NewAccount("Quintans", 100)
			require.NoError(t, err)
			acc.Deposit(30)
			err = es.Create(ctx, acc)
			require.NoError(t, err)

			// resume from the last position, by using the same sinker and a new connection
			errs = feeding(ctx, cfg, tt.partitionSlots, data, eventsTable)

			time.Sleep(5 * time.Second)
			events = data.GetEvents()
			require.Equal(t, 5, len(events), "event size")

			cancel()
			for i := 0; i < len(tt.partitionSlots); i++ {
				require.NoError(t, <-errs, "Error feeding #2: %d", i)
			}

			// resume from the beginning
			data = test.NewMockSinkData[ids.AggID]()
			ctx, cancel = context.WithCancel(context.Background())
			errs = feeding(ctx, cfg, tt.partitionSlots, data, eventsTable)

			time.Sleep(5 * time.Second)
			events = data.GetEvents()
			require.Equal(t, 5, len(events), "event size")

			cancel()
			for i := 0; i < len(tt.partitionSlots); i++ {
				require.NoError(t, <-errs, "Error feeding #3: %d", i)
			}
		})
	}
}

func partitionSize(slots []slot) uint32 {
	var partitions uint32
	for _, v := range slots {
		if v.high > partitions {
			partitions = v.high
		}
	}
	return partitions
}

func feeding(ctx context.Context, dbConfig mysql.DBConfig, slots []slot, data *test.MockSinkData[ids.AggID], coll string) chan error {
	partitions := partitionSize(slots)

	errCh := make(chan error, len(slots))
	var wg sync.WaitGroup
	for _, v := range slots {
		mockSink := test.NewMockSink(data, partitions, v.low, v.high)
		listener, err := mysql.NewFeed(logger, dbConfig, mockSink, mysql.WithFeedEventsTable[ids.AggID](coll), mysql.WithFlavour[ids.AggID](Flavour()))
		if err != nil {
			panic(err)
		}

		wg.Add(1)
		go func() {
			wg.Done()
			err := listener.Run(ctx)
			if err != nil && !errors.Is(err, context.Canceled) {
				errCh <- err
			} else {
				errCh <- nil
			}
		}()
	}
	// wait for all goroutines to run
	wg.Wait()
	return errCh
}
