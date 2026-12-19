package ids

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRoundTrips(t *testing.T) {
	id := New()
	require.NotEqual(t, Zero, id)

	parsed, err := Parse(id.String())
	require.NoError(t, err)
	require.Equal(t, id, parsed)

	text, err := id.MarshalText()
	require.NoError(t, err)
	require.Equal(t, id.String(), string(text))

	var unmarshaled AggID
	require.NoError(t, unmarshaled.UnmarshalText(text))
	require.Equal(t, id, unmarshaled)

	v, err := id.Value()
	require.NoError(t, err)
	require.Equal(t, id.String(), v)

	var scanned AggID
	require.NoError(t, scanned.Scan(id.String()))
	require.Equal(t, id, scanned)
	scanned = Zero
	require.NoError(t, scanned.Scan([]byte(id.String())))
	require.Equal(t, id, scanned)
}

func TestInvalidInput(t *testing.T) {
	_, err := Parse("nope")
	require.Error(t, err)
	// the right size, with characters that are not part of the encoding
	_, err = Parse("!!!!!!!!!!!!!!!!!!!!!!!!!!")
	require.Error(t, err)

	var id AggID
	require.Error(t, id.UnmarshalText([]byte("nope")))
	require.Error(t, id.UnmarshalText([]byte("!!!!!!!!!!!!!!!!!!!!!!!!!!")))
	require.Error(t, id.Scan("nope"))
	require.Error(t, id.Scan(42))

	// NULL leaves the ID as it is
	require.NoError(t, id.Scan(nil))
	require.Equal(t, Zero, id)
}
