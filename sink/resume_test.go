package sink

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/encoding"
)

type memKV struct {
	mu   sync.Mutex
	data map[string]string
}

func (m *memKV) Put(_ context.Context, key, value string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = value
	return nil
}

func TestResumeSaverFlushesOnClose(t *testing.T) {
	kv := &memKV{data: map[string]string{}}
	saver := NewResumeSaver(slog.New(slog.DiscardHandler), kv)

	for _, token := range []string{"1", "2", "3"} {
		saver.Save("topic#1", encoding.Base64(token))
	}
	saver.Close()

	require.Equal(t, encoding.Base64("3").String(), kv.data["topic#1"], "the last token must win")

	// closing again and saving after closing must neither block nor panic
	saver.Close()
	saver.Save("topic#1", encoding.Base64("4"))
	require.Equal(t, encoding.Base64("3").String(), kv.data["topic#1"])
}
