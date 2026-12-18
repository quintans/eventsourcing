//go:build consul

package consullock_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	testcontainers "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/quintans/eventsourcing/dist"
	"github.com/quintans/eventsourcing/dist/consullock"
)

func SetupConsul(t *testing.T) string {
	ctx := context.Background()
	tcpPort := "8500"

	req := testcontainers.ContainerRequest{
		Image:        "hashicorp/consul:1.22",
		Cmd:          []string{"agent", "-dev", "-client=0.0.0.0"},
		ExposedPorts: []string{tcpPort + "/tcp"},
		WaitingFor:   wait.ForListeningPort(tcpPort),
	}
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		assert.NoError(t, container.Terminate(context.Background()))
	})

	ip, err := container.Host(ctx)
	require.NoError(t, err)

	port, err := container.MappedPort(ctx, tcpPort)
	require.NoError(t, err)

	consulAddr := fmt.Sprintf("%s:%s", ip, port.Port())
	time.Sleep(2 * time.Second) // hackish wait strategy

	return consulAddr
}

func TestConsul(t *testing.T) {
	lockKey := "123"
	ctx := context.Background()
	addr := SetupConsul(t)

	pool1, err := consullock.NewPool(addr)
	require.NoError(t, err)

	lock1 := pool1.NewLock(lockKey, 10*time.Second)
	done1, err := lock1.Lock(ctx)
	require.NoError(t, err)
	require.NotNil(t, done1, "Expected to acquire lock")

	time.Sleep(time.Second)

	pool2, err := consullock.NewPool(addr)
	require.NoError(t, err)

	lock2 := pool2.NewLock(lockKey, 10*time.Second)
	_, err = lock2.Lock(ctx)
	require.ErrorIs(t, err, dist.ErrLockAlreadyAcquired)

	err = lock1.Unlock(ctx)
	require.NoError(t, err)

	done2, err := lock2.Lock(ctx)
	require.NoError(t, err)
	require.NotNil(t, done2, "Expected to acquire lock")

	start := time.Now()
	pause := 3 * time.Second

	go func() {
		time.Sleep(pause)
		er := lock2.Unlock(ctx)
		require.NoError(t, er)
	}()

	err = lock1.WaitForUnlock(ctx)
	require.NoError(t, err)
	require.True(t, time.Since(start) > pause, "Waiting duration for lock was too short")

	_, err = lock1.Lock(ctx)
	require.NoError(t, err)
	err = lock1.Unlock(ctx)
	require.NoError(t, err)
}
