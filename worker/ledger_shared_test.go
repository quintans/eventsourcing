//go:build consul || redis

package worker_test

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/worker"
)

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
