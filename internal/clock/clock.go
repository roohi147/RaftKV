package clock

import (
	"sync"
	"time"
)

// Timer abstracts time.Timer so Raft's event loop can run deterministically in tests.
type Timer interface {
	C() <-chan time.Time
	Reset(d time.Duration) bool
	Stop() bool
}

// Clock abstracts wall-clock time and timer creation.
type Clock interface {
	Now() time.Time
	Since(t time.Time) time.Duration
	NewTimer(d time.Duration) Timer
	After(d time.Duration) <-chan time.Time
}

// RealClock delegates to the Go standard library time package.
type RealClock struct{}

// NewReal returns a Clock backed by real OS time.
func NewReal() *RealClock {
	return &RealClock{}
}

// Now returns the current local time.
func (RealClock) Now() time.Time {
	return time.Now()
}

// Since returns the time elapsed since t.
func (RealClock) Since(t time.Time) time.Duration {
	return time.Since(t)
}

// NewTimer creates a standard time.Timer wrapped as a Timer.
func (RealClock) NewTimer(d time.Duration) Timer {
	return &realTimer{t: time.NewTimer(d)}
}

// After waits for d to elapse and then sends the current time on the returned channel.
func (RealClock) After(d time.Duration) <-chan time.Time {
	return time.After(d)
}

type realTimer struct {
	t *time.Timer
}

func (r *realTimer) C() <-chan time.Time        { return r.t.C }
func (r *realTimer) Reset(d time.Duration) bool { return r.t.Reset(d) }
func (r *realTimer) Stop() bool                 { return r.t.Stop() }

// FakeClock is a deterministic, manually driven Clock for unit and simulation tests.
type FakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

// NewFake creates a FakeClock initialized to start (defaults to Unix epoch + 1s if zero).
func NewFake(start time.Time) *FakeClock {
	if start.IsZero() {
		start = time.Unix(1, 0).UTC()
	}
	return &FakeClock{now: start}
}

// Now returns the current simulated time.
func (f *FakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Since returns the simulated duration elapsed since t.
func (f *FakeClock) Since(t time.Time) time.Duration {
	return f.Now().Sub(t)
}

// NewTimer creates a deterministic timer that fires when Advance/Set reaches now+d.
func (f *FakeClock) NewTimer(d time.Duration) Timer {
	f.mu.Lock()
	defer f.mu.Unlock()

	ft := &fakeTimer{
		clock:    f,
		ch:       make(chan time.Time, 1),
		deadline: f.now.Add(d),
		active:   true,
	}
	if d <= 0 {
		ft.active = false
		ft.ch <- f.now
		return ft
	}
	f.timers = append(f.timers, ft)
	return ft
}

// After returns a channel that receives the simulated time once d has elapsed.
func (f *FakeClock) After(d time.Duration) <-chan time.Time {
	return f.NewTimer(d).C()
}

// Advance moves simulated time forward by d and fires all due timers.
func (f *FakeClock) Advance(d time.Duration) {
	if d < 0 {
		return
	}
	f.mu.Lock()
	target := f.now.Add(d)
	f.advanceLocked(target)
	f.mu.Unlock()
}

// Set moves simulated time forward to target and fires all due timers.
func (f *FakeClock) Set(target time.Time) {
	f.mu.Lock()
	if target.After(f.now) {
		f.advanceLocked(target)
	}
	f.mu.Unlock()
}

// PendingTimers returns the number of currently active timers.
func (f *FakeClock) PendingTimers() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, ft := range f.timers {
		if ft.active {
			count++
		}
	}
	return count
}

func (f *FakeClock) advanceLocked(target time.Time) {
	f.now = target
	remaining := f.timers[:0]
	for _, ft := range f.timers {
		if !ft.active {
			continue
		}
		if !ft.deadline.After(target) {
			ft.active = false
			select {
			case ft.ch <- target:
			default:
			}
			continue
		}
		remaining = append(remaining, ft)
	}
	f.timers = remaining
}

type fakeTimer struct {
	clock    *FakeClock
	ch       chan time.Time
	deadline time.Time
	active   bool
}

func (ft *fakeTimer) C() <-chan time.Time {
	return ft.ch
}

func (ft *fakeTimer) Reset(d time.Duration) bool {
	ft.clock.mu.Lock()
	defer ft.clock.mu.Unlock()

	wasActive := ft.active
	// Drain stale buffered tick if any, matching Go 1.23+ timer semantics.
	select {
	case <-ft.ch:
	default:
	}

	if d <= 0 {
		ft.active = false
		ft.ch <- ft.clock.now
		return wasActive
	}

	ft.deadline = ft.clock.now.Add(d)
	if !ft.active {
		ft.active = true
		ft.clock.timers = append(ft.clock.timers, ft)
	}
	return wasActive
}

func (ft *fakeTimer) Stop() bool {
	ft.clock.mu.Lock()
	defer ft.clock.mu.Unlock()

	wasActive := ft.active
	ft.active = false
	select {
	case <-ft.ch:
	default:
	}
	return wasActive
}
