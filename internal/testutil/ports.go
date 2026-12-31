// Package testutil provides helpers shared by RaftKV's test suites.
package testutil

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"
)

// Test ports come from a range below the default ephemeral range on Linux
// (32768+), macOS and Windows (49152+). The kernel therefore never hands one out
// for an outgoing connection or a ":0" listener between the moment a test picks
// the port and the moment its server binds it.
const (
	portRangeStart = 21000
	portRangeEnd   = 32000
	portBlockSize  = 200
	portBlocks     = (portRangeEnd - portRangeStart) / portBlockSize
)

// ports is process-wide because port ownership is process-wide.
var ports portAllocator

// portAllocator hands out ports from a block owned by the current process.
// `go test ./...` runs packages as parallel processes, so each process claims a
// block by holding a listener on the block's first port until it exits.
type portAllocator struct {
	mu    sync.Mutex
	guard net.Listener
	base  int
	next  int
}

// FreeAddr returns a loopback host:port that is safe to bind later in the test.
func FreeAddr(tb testing.TB) string {
	tb.Helper()
	return FreeAddrs(tb, 1)[0]
}

// FreeAddrs returns count distinct loopback host:port addresses.
func FreeAddrs(tb testing.TB, count int) []string {
	tb.Helper()
	addrs, err := ports.take(count)
	if err != nil {
		tb.Fatalf("testutil: reserve %d ports: %v", count, err)
	}
	return addrs
}

func (a *portAllocator) take(count int) ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.guard == nil {
		if err := a.claimBlock(); err != nil {
			return nil, err
		}
	}
	addrs := make([]string, 0, count)
	for tried := 1; tried < portBlockSize && len(addrs) < count; tried++ {
		addr := loopback(a.base + a.next)
		a.next++
		if a.next == portBlockSize {
			a.next = 1 // Offset 0 is the guard port.
		}
		if canBind(addr) {
			addrs = append(addrs, addr)
		}
	}
	if len(addrs) < count {
		return nil, fmt.Errorf("only %d ports free in block %d", len(addrs), a.base)
	}
	return addrs, nil
}

func (a *portAllocator) claimBlock() error {
	first := os.Getpid() % portBlocks
	for i := range portBlocks {
		base := portRangeStart + (first+i)%portBlocks*portBlockSize
		lis, err := net.Listen("tcp", loopback(base))
		if err != nil {
			continue // Owned by another test process.
		}
		a.guard, a.base, a.next = lis, base, 1
		return nil
	}
	return fmt.Errorf("no free port block in %d-%d", portRangeStart, portRangeEnd)
}

func canBind(addr string) bool {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return false
	}
	return lis.Close() == nil
}

func loopback(port int) string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
}
