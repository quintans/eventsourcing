//go:build unit

package encoding

import (
	"encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

type TestBase64 struct {
	Bin Base64
}

func TestBase64Marshall(t *testing.T) {
	test := TestBase64{
		Bin: []byte{1, 2, 3, 4, 5, 6},
	}
	b, err := json.Marshal(test)
	require.NoError(t, err)
	require.Equal(t, `{"Bin":"AQIDBAUG"}`, string(b))

	test2 := TestBase64{}
	err = json.Unmarshal(b, &test2)
	require.NoError(t, err)
	require.Equal(t, test, test2)
}

func TestBase64JSON(t *testing.T) {
	for _, b := range []Base64{nil, {}, {1, 2}} {
		data, err := json.Marshal(b)
		require.NoError(t, err)
		var got Base64
		require.NoError(t, json.Unmarshal(data, &got))
		require.Equal(t, b, got)
	}
	for _, invalid := range []string{"0", "12", "[]", "{}"} {
		var got Base64
		require.Error(t, json.Unmarshal([]byte(invalid), &got))
	}
}
