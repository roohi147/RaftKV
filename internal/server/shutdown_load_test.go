package server

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/pkg/client"
)

func TestRuntimeShutdownUnderConcurrentWorkloadNoDeadlockOrLeak(t *testing.T) {
	t.Parallel()

	rt := startSingleNodeRuntime(t, "memory")
	cl, err := client.New(client.Options{
		Addrs:       []string{rt.ClientAddr()},
		MaxAttempts: 2,
		RPCTimeout:  500 * time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, cl.Close()) }()

	var wg sync.WaitGroup
	stopWorkers := make(chan struct{})
	for w := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			ctx := context.Background()
			i := 0
			for {
				select {
				case <-stopWorkers:
					return
				default:
					callCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
					switch i % 3 {
					case 0:
						if _, err := cl.Put(callCtx, fmt.Sprintf("load-%d-%d", worker, i%10), []byte("payload")); err != nil {
							i++
						}
					case 1:
						if _, err := cl.ScanPrefix(callCtx, "load-", client.ScanOptions{Limit: 5}); err != nil {
							i++
						}
					case 2:
						if _, err := cl.BeginTxn().Put(fmt.Sprintf("t-%d", worker), []byte("1")).Commit(callCtx); err != nil {
							i++
						}
					}
					cancel()
					i++
				}
			}
		}(w)
	}

	time.Sleep(250 * time.Millisecond)
	stopCtx, cancelStop := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancelStop()
	require.NoError(t, rt.Stop(stopCtx))
	close(stopWorkers)
	wg.Wait()
}
