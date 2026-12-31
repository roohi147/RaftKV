package testutil

import (
	"net"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFreeAddrsAreUniqueAcrossGoroutines(t *testing.T) {
	t.Parallel()

	const workers, perWorker = 8, 6
	results := make([][]string, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = FreeAddrs(t, perWorker)
		}()
	}
	wg.Wait()

	seen := make(map[string]bool)
	for _, addrs := range results {
		require.Len(t, addrs, perWorker)
		for _, addr := range addrs {
			require.False(t, seen[addr], "address %s handed out twice", addr)
			seen[addr] = true
		}
	}
}

func TestAllocatorsClaimSeparateBlocksAndSkipBusyPorts(t *testing.T) {
	t.Parallel()

	var a, b portAllocator
	first, err := a.take(1)
	require.NoError(t, err)
	defer func() { require.NoError(t, a.guard.Close()) }()
	_, err = b.take(1)
	require.NoError(t, err)
	defer func() { require.NoError(t, b.guard.Close()) }()
	require.NotEqual(t, a.base, b.base)

	// Occupy the next port and check that the allocator steps over it.
	busy, err := net.Listen("tcp", loopback(a.base+a.next))
	require.NoError(t, err)
	defer func() { require.NoError(t, busy.Close()) }()
	next, err := a.take(1)
	require.NoError(t, err)
	require.NotEqual(t, first[0], next[0])
	require.NotEqual(t, busy.Addr().String(), next[0])
}
