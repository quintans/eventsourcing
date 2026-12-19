//go:build consul

package worker_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	testcontainers "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/quintans/eventsourcing/worker"
)

func setupConsul(t *testing.T) string {
	ctx := context.Background()
	tcpPort := "8500"

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "hashicorp/consul:1.22",
			Cmd:          []string{"agent", "-dev", "-client=0.0.0.0"},
			ExposedPorts: []string{tcpPort + "/tcp"},
			WaitingFor:   wait.ForListeningPort(tcpPort),
		},
		Started: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, container.Terminate(context.Background()))
	})

	ip, err := container.Host(ctx)
	require.NoError(t, err)
	port, err := container.MappedPort(ctx, tcpPort)
	require.NoError(t, err)

	time.Sleep(2 * time.Second) // hackish wait strategy

	return fmt.Sprintf("%s:%s", ip, port.Port())
}

func peerWorkers(t *testing.T, ledger worker.Ledger) map[string][]string {
	peers, err := ledger.Peers(context.Background())
	require.NoError(t, err)

	out := map[string][]string{}
	for _, p := range peers {
		workers := slices.Clone(p.Workers)
		slices.Sort(workers)
		out[p.Name] = workers
	}
	return out
}

func TestConsulLedger(t *testing.T) {
	ctx := context.Background()
	addr := setupConsul(t)

	var ledgers []worker.Ledger
	for range 3 {
		l, err := worker.NewConsulLedger(addr, "ledger", 10*time.Second)
		require.NoError(t, err)
		ledgers = append(ledgers, l)
	}

	require.NoError(t, ledgers[0].Register(ctx, []string{"a", "b"}))
	require.NoError(t, ledgers[1].Register(ctx, []string{"c"}))
	// a peer without workers is still a peer
	require.NoError(t, ledgers[2].Register(ctx, nil))

	// every peer sees all the others
	for _, l := range ledgers {
		require.Equal(t, map[string][]string{
			ledgers[0].Name(): {"a", "b"},
			ledgers[1].Name(): {"c"},
			ledgers[2].Name(): nil,
		}, peerWorkers(t, l))
	}

	// registering again replaces the workers
	require.NoError(t, ledgers[0].Register(ctx, []string{"b"}))
	require.Equal(t, []string{"b"}, peerWorkers(t, ledgers[1])[ledgers[0].Name()])

	// a closed ledger leaves the list, and it can come back
	require.NoError(t, ledgers[0].Close(ctx))
	require.NotContains(t, peerWorkers(t, ledgers[1]), ledgers[0].Name())

	require.NoError(t, ledgers[0].Register(ctx, []string{"a"}))
	require.Equal(t, []string{"a"}, peerWorkers(t, ledgers[1])[ledgers[0].Name()])
}
