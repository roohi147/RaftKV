package security

import (
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultMaxRateBuckets = 4096
	bucketIdleTTL         = 10 * time.Minute
)

type rateBucket struct {
	tokens   float64
	lastRef  time.Time
	lastSeen time.Time
}

// RateLimiter implements a bounded per-client token bucket limiter.
type RateLimiter struct {
	rps   float64
	burst float64
	nowFn func() time.Time

	mu      sync.Mutex
	buckets map[string]*rateBucket
}

// NewRateLimiter constructs a per-client token bucket limiter.
// When rps <= 0, Allow always permits requests.
func NewRateLimiter(rps float64, burst int, nowFn func() time.Time) *RateLimiter {
	if rps <= 0 {
		return nil
	}
	if burst <= 0 {
		burst = max(1, int(rps))
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return &RateLimiter{
		rps:     rps,
		burst:   float64(burst),
		nowFn:   nowFn,
		buckets: make(map[string]*rateBucket),
	}
}

// Allow consumes one token for key and returns false when rate-limited.
func (l *RateLimiter) Allow(key string) bool {
	if l == nil {
		return true
	}
	if key == "" {
		key = "anonymous"
	}
	now := l.nowFn()

	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.buckets) >= defaultMaxRateBuckets {
		for k, b := range l.buckets {
			if now.Sub(b.lastSeen) > bucketIdleTTL {
				delete(l.buckets, k)
			}
		}
		if len(l.buckets) >= defaultMaxRateBuckets {
			for k := range l.buckets {
				delete(l.buckets, k)
				break
			}
		}
	}

	b, ok := l.buckets[key]
	if !ok {
		l.buckets[key] = &rateBucket{
			tokens:   l.burst - 1.0,
			lastRef:  now,
			lastSeen: now,
		}
		return true
	}
	elapsed := now.Sub(b.lastRef).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * l.rps
		if b.tokens > l.burst {
			b.tokens = l.burst
		}
		b.lastRef = now
	}
	b.lastSeen = now
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

// ConcurrencyLimiter caps total concurrent in-flight RPC executions.
type ConcurrencyLimiter struct {
	limit  int64
	active atomic.Int64
}

// NewConcurrencyLimiter creates a non-blocking concurrency limiter.
// Returns nil when maxConcurrent <= 0.
func NewConcurrencyLimiter(maxConcurrent int) *ConcurrencyLimiter {
	if maxConcurrent <= 0 {
		return nil
	}
	return &ConcurrencyLimiter{limit: int64(maxConcurrent)}
}

// TryAcquire reserves one execution slot or returns false if at limit.
func (c *ConcurrencyLimiter) TryAcquire() bool {
	if c == nil {
		return true
	}
	for {
		cur := c.active.Load()
		if cur >= c.limit {
			return false
		}
		if c.active.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// Release frees a previously acquired execution slot.
func (c *ConcurrencyLimiter) Release() {
	if c == nil {
		return
	}
	c.active.Add(-1)
}
