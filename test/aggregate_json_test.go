//go:build unit

package test

import (
	"testing"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/util/ids"
	"github.com/stretchr/testify/require"
)

func TestLegacySnapshotUpcast(t *testing.T) {
	id := ids.New()
	codec := NewJSONCodecWithUpcaster()
	meta := eventsourcing.DecoderMeta[ids.AggID]{Kind: KindAccount, AggregateID: id}
	value, err := codec.Decode([]byte(`{"status":"OPEN","balance":100,"owner":"Paulo Pereira"}`), meta)
	require.NoError(t, err)
	body, err := codec.Encode(value)
	require.NoError(t, err)
	require.Equal(t, `{"status":"OPEN","balance":100,"owner":{"firstName":"Paulo","lastName":"Pereira"}}`, string(body))

	meta.Kind = KindAccountV2
	restored, err := codec.Decode(body, meta)
	require.NoError(t, err)
	account := restored.(*AccountV2)
	require.Equal(t, id, account.GetID())
	require.Equal(t, "Pereira", account.Owner().LastName())
	require.NoError(t, account.Deposit(5))
	require.Equal(t, int64(105), account.Balance())
	require.NoError(t, account.UpdateOwner("Jane Smith"))
	require.Equal(t, "Smith", account.Owner().LastName())
}
