package eventid_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/eventid"
)

// The IDs generated at the same time, by different aggregates, are different.
func TestIDsGeneratedAtTheSameTimeAreUnique(t *testing.T) {
	const (
		routines = 8
		each     = 5000
	)
	now := time.Now()
	for name, generate := range map[string]func() eventid.EventID{
		"NewWithTime":     func() eventid.EventID { return eventid.NewWithTime(now) },
		"NewGenerator":    func() eventid.EventID { return eventid.NewGenerator(now.Add(time.Hour)).NewID() },
		"NewGeneratorNow": func() eventid.EventID { return eventid.NewGeneratorNow().NewID() },
	} {
		t.Run(name, func(t *testing.T) {
			ids := make([][]eventid.EventID, routines)
			var wg sync.WaitGroup
			for r := range routines {
				wg.Go(func() {
					for range each {
						ids[r] = append(ids[r], generate())
					}
				})
			}
			wg.Wait()

			seen := map[eventid.EventID]bool{}
			for _, list := range ids {
				for _, id := range list {
					seen[id] = true
				}
			}
			require.Len(t, seen, routines*each)
		})
	}
}

func TestMaxIsLaterThanAnyOther(t *testing.T) {
	require.Positive(t, eventid.Max.Compare(eventid.NewWithTime(time.Now().AddDate(1000, 0, 0))))

	// the databases compare the text
	require.Greater(t, eventid.Max.String(), eventid.New().String())
	parsed, err := eventid.Parse(eventid.Max.String())
	require.NoError(t, err)
	require.Equal(t, eventid.Max, parsed)
}
