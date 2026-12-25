package clock

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestFakeClockDeterministicTimers(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fc := NewFake(start)
	require.Equal(t, start, fc.Now())

	tm := fc.NewTimer(100 * time.Millisecond)
	require.Equal(t, 1, fc.PendingTimers())

	fc.Advance(50 * time.Millisecond)
	select {
	case <-tm.C():
		t.Fatal("timer fired too early")
	default:
	}

	fc.Advance(50 * time.Millisecond)
	firedAt := <-tm.C()
	require.Equal(t, start.Add(100*time.Millisecond), firedAt)
	require.Equal(t, 0, fc.PendingTimers())

	// Reset and Stop semantics.
	require.False(t, tm.Reset(200*time.Millisecond))
	require.Equal(t, 1, fc.PendingTimers())
	require.True(t, tm.Stop())
	require.Equal(t, 0, fc.PendingTimers())
	fc.Advance(500 * time.Millisecond)
	select {
	case <-tm.C():
		t.Fatal("stopped timer should not fire")
	default:
	}

	// After and Set.
	ch := fc.After(10 * time.Millisecond)
	fc.Set(fc.Now().Add(10 * time.Millisecond))
	<-ch
	require.Equal(t, 610*time.Millisecond, fc.Since(start))
}

func TestRealClockBasic(t *testing.T) {
	t.Parallel()

	rc := NewReal()
	t0 := rc.Now()
	tm := rc.NewTimer(5 * time.Millisecond)
	<-tm.C()
	require.GreaterOrEqual(t, rc.Since(t0), 4*time.Millisecond)
	tm.Reset(10 * time.Millisecond)
	tm.Stop()
	<-rc.After(2 * time.Millisecond)
}
