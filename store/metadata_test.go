package store_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store"
)

func TestDecodeMetadata(t *testing.T) {
	for _, data := range []string{"", "null", "{}"} {
		meta, err := store.DecodeMetadata([]byte(data))
		require.NoError(t, err)
		require.Nil(t, meta, data)
	}

	want := eventsourcing.Metadata{"actor": `José "Zé" 🙂`, "trace.id": ""}
	data, err := store.EncodeMetadata(want)
	require.NoError(t, err)
	meta, err := store.DecodeMetadata([]byte(data))
	require.NoError(t, err)
	require.Equal(t, want, meta)

	for _, data := range []string{"text", "[]", `{"actor":1}`} {
		_, err := store.DecodeMetadata([]byte(data))
		require.Error(t, err, data)
	}
}
