package eventid

import (
	"encoding/json/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseAndString(t *testing.T) {
	id := New()
	parsed, err := Parse(id.String())
	require.NoError(t, err)
	require.Equal(t, id, parsed)

	// the zero ID is an empty string, both ways
	require.Empty(t, Zero.String())
	parsed, err = Parse("")
	require.NoError(t, err)
	require.True(t, parsed.IsZero())

	_, err = Parse("too-short")
	require.ErrorIs(t, err, ErrInvalidStringSize)
	_, err = Parse("!!!!!!!!!!!!!!!!!!!!!!!!!!")
	require.Error(t, err)
}

func TestJSON(t *testing.T) {
	type doc struct {
		ID EventID `json:"id"`
	}
	in := doc{ID: New()}
	data, err := json.Marshal(in)
	require.NoError(t, err)
	require.JSONEq(t, `{"id":"`+in.ID.String()+`"}`, string(data))

	var out doc
	require.NoError(t, json.Unmarshal(data, &out))
	require.Equal(t, in, out)
}

func TestScanAndValue(t *testing.T) {
	id := New()

	var scanned EventID
	require.NoError(t, scanned.Scan(id.String()))
	require.Equal(t, id, scanned)

	scanned = Zero
	require.NoError(t, scanned.Scan([]byte(id.String())))
	require.Equal(t, id, scanned)

	require.NoError(t, scanned.Scan(nil))
	require.True(t, scanned.IsZero())

	require.Error(t, scanned.Scan("bad"))
	require.Error(t, scanned.Scan([]byte("bad")))
	require.Error(t, scanned.Scan(42))

	v, err := id.Value()
	require.NoError(t, err)
	require.Equal(t, id.String(), v)
}

func TestIDsAreOrderedByTime(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)

	earlier := NewWithTime(now)
	later := NewWithTime(now.Add(time.Second))
	require.Negative(t, earlier.Compare(later))
	require.Positive(t, later.Compare(earlier))
	require.Zero(t, earlier.Compare(earlier))
	require.True(t, earlier.Time().Equal(now))

	// TimeOnly is the lowest ID of its millisecond
	require.LessOrEqual(t, TimeOnly(now).Compare(earlier), 0)
	require.True(t, TimeOnly(now).Time().Equal(now))

	// OffsetTime moves the time and keeps the rest
	moved := earlier.OffsetTime(-time.Minute)
	require.True(t, moved.Time().Equal(now.Add(-time.Minute)))
	require.Equal(t, earlier, moved.OffsetTime(time.Minute))
}

func TestNewAfterTime(t *testing.T) {
	// a time in the future, as if the last event came from a node with its clock ahead
	last := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	id := NewAfterTime(last)
	require.True(t, id.Time().Equal(last.Add(time.Millisecond)), "must be 1ms after the last event")

	// a time in the past does not hold the ID back
	id = NewAfterTime(time.Now().Add(-time.Hour))
	require.WithinDuration(t, time.Now(), id.Time(), time.Second)
}

func TestGeneratorNeverGoesBeforeItsStart(t *testing.T) {
	last := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	gen := NewGenerator(last)

	previous := TimeOnly(last)
	for range 100 {
		id := gen.NewID()
		require.True(t, id.Time().After(last))
		require.Positive(t, id.Compare(previous))
		previous = id
	}
}
