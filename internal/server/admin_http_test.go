package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestAdminServerHealthAndReadiness(t *testing.T) {
	t.Parallel()

	var ready atomic.Bool
	adm, err := NewAdminServer(AdminOptions{
		Addr: "127.0.0.1:0",
		ReadyFn: func() (bool, string) {
			if !ready.Load() {
				return false, "waiting for leader"
			}
			return true, ""
		},
	})
	require.NoError(t, err)
	require.NoError(t, adm.Start())
	baseURL := "http://" + adm.Addr()
	client := &http.Client{Timeout: 2 * time.Second}
	defer func() {
		// Close idle keep-alive sockets (including any speculative dial in StateNew)
		// before graceful server shutdown so net/http does not wait 5s (Go issue #22682).
		client.CloseIdleConnections()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		require.NoError(t, adm.Shutdown(ctx))
	}()

	// /healthz always 200.
	resp, err := client.Get(baseURL + "/healthz")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	// /readyz returns 503 while not ready.
	resp, err = client.Get(baseURL + "/readyz")
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	var payload map[string]string
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&payload))
	require.Equal(t, "not_ready", payload["status"])
	require.Equal(t, "waiting for leader", payload["reason"])
	require.NoError(t, resp.Body.Close())

	// /readyz returns 200 once ready.
	ready.Store(true)
	resp, err = client.Get(baseURL + "/readyz")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	// /debug/pprof/ and /metrics respond 200.
	resp, err = client.Get(baseURL + "/metrics")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	resp, err = client.Get(baseURL + "/debug/pprof/")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
}
