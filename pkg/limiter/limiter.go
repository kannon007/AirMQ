package limiter

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultMaxIPBuckets is the default cap on tracked per-IP rate limit buckets.
	DefaultMaxIPBuckets = 65536
	// DefaultIPBucketTTL is the default idle expiration duration for per-IP rate limit buckets.
	DefaultIPBucketTTL = 10 * time.Minute
)

// TokenBucket implements a thread-safe token bucket rate limiter.
type TokenBucket struct {
	rate       float64 // Tokens added per second
	burst      float64 // Maximum burst capacity
	tokens     float64 // Currently available tokens
	lastRefill time.Time
	mu         sync.Mutex
}

// NewTokenBucket creates a token bucket with rate (tokens/sec) and burst capacity.
// When rate > 0 and burst < 1, burst is clamped to 1.
func NewTokenBucket(rate float64, burst int64) *TokenBucket {
	if rate > 0 && burst < 1 {
		burst = 1
	}
	return &TokenBucket{
		rate:       rate,
		burst:      float64(burst),
		tokens:     float64(burst),
		lastRefill: time.Now(),
	}
}

// Allow consumes 1 token if available, returning true if allowed or false if rate limited.
func (tb *TokenBucket) Allow() bool {
	return tb.AllowN(time.Now(), 1)
}

// AllowN consumes n tokens if available at time `now`.
func (tb *TokenBucket) AllowN(now time.Time, n float64) bool {
	if tb == nil || tb.rate <= 0 {
		return true // Unlimited
	}

	tb.mu.Lock()
	defer tb.mu.Unlock()

	// Calculate refilled tokens based on elapsed duration
	elapsed := now.Sub(tb.lastRefill).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}
	tb.lastRefill = now

	tb.tokens += elapsed * tb.rate
	if tb.tokens > tb.burst {
		tb.tokens = tb.burst
	}

	if tb.tokens >= n {
		tb.tokens -= n
		return true
	}

	return false
}

// ConnLimiterConfig configures connection rate limiting.
type ConnLimiterConfig struct {
	GlobalRate   float64       // Max new connections per second across all IPs (0 for unlimited)
	GlobalBurst  int64         // Global burst capacity
	IPRate       float64       // Max new connections per second per IP (0 for unlimited)
	IPBurst      int64         // Per-IP burst capacity
	MaxIPBuckets int           // Maximum per-IP buckets retained in memory (default DefaultMaxIPBuckets)
	IPBucketTTL  time.Duration // Idle TTL for evicting stale per-IP buckets (default DefaultIPBucketTTL)
}

type ipBucketEntry struct {
	bucket   *TokenBucket
	lastSeen atomic.Int64
}

// ConnLimiter throttles incoming connection handshake rates to prevent connection storms.
type ConnLimiter struct {
	cfg          ConnLimiterConfig
	global       *TokenBucket
	maxIPBuckets int
	ipBucketTTL  time.Duration
	ipMu         sync.RWMutex
	ipBuckets    map[string]*ipBucketEntry
	lastSweep    atomic.Int64
}

// NewConnLimiter creates a new ConnLimiter.
func NewConnLimiter(cfg ConnLimiterConfig) *ConnLimiter {
	if cfg.GlobalRate > 0 && cfg.GlobalBurst < 1 {
		cfg.GlobalBurst = 1
	}
	if cfg.IPRate > 0 && cfg.IPBurst < 1 {
		cfg.IPBurst = 1
	}
	maxBuckets := cfg.MaxIPBuckets
	if maxBuckets <= 0 {
		maxBuckets = DefaultMaxIPBuckets
	}
	ttl := cfg.IPBucketTTL
	if ttl <= 0 {
		ttl = DefaultIPBucketTTL
	}
	var global *TokenBucket
	if cfg.GlobalRate > 0 {
		global = NewTokenBucket(cfg.GlobalRate, cfg.GlobalBurst)
	}
	cl := &ConnLimiter{
		cfg:          cfg,
		global:       global,
		maxIPBuckets: maxBuckets,
		ipBucketTTL:  ttl,
		ipBuckets:    make(map[string]*ipBucketEntry),
	}
	cl.lastSweep.Store(time.Now().UnixNano())
	return cl
}

// Allow checks whether a connection from remoteAddr is permitted under current rate limits.
func (cl *ConnLimiter) Allow(remoteAddr string) bool {
	if cl == nil {
		return true
	}

	// 1. Check global rate limit
	if cl.global != nil && !cl.global.Allow() {
		return false
	}

	// 2. Check per-IP rate limit
	if cl.cfg.IPRate > 0 {
		host, _, err := net.SplitHostPort(remoteAddr)
		if err != nil {
			host = remoteAddr
		}
		nowNano := time.Now().UnixNano()

		cl.ipMu.RLock()
		entry, ok := cl.ipBuckets[host]
		cl.ipMu.RUnlock()

		if ok {
			entry.lastSeen.Store(nowNano)
			return entry.bucket.Allow()
		}

		cl.ipMu.Lock()
		entry, ok = cl.ipBuckets[host]
		if !ok {
			cl.evictIfNeededLocked(nowNano)
			entry = &ipBucketEntry{
				bucket: NewTokenBucket(cl.cfg.IPRate, cl.cfg.IPBurst),
			}
			entry.lastSeen.Store(nowNano)
			cl.ipBuckets[host] = entry
		} else {
			entry.lastSeen.Store(nowNano)
		}
		cl.ipMu.Unlock()

		return entry.bucket.Allow()
	}

	return true
}

func (cl *ConnLimiter) evictIfNeededLocked(nowNano int64) {
	ttlNano := cl.ipBucketTTL.Nanoseconds()
	if len(cl.ipBuckets) >= cl.maxIPBuckets || nowNano-cl.lastSweep.Load() >= ttlNano {
		for k, e := range cl.ipBuckets {
			if nowNano-e.lastSeen.Load() >= ttlNano {
				delete(cl.ipBuckets, k)
			}
		}
		cl.lastSweep.Store(nowNano)
	}
	if len(cl.ipBuckets) >= cl.maxIPBuckets {
		// Evict oldest seen entries until below cap
		toEvict := len(cl.ipBuckets) - cl.maxIPBuckets + 1
		for i := 0; i < toEvict; i++ {
			var oldestKey string
			var oldestSeen int64
			first := true
			for k, e := range cl.ipBuckets {
				seen := e.lastSeen.Load()
				if first || seen < oldestSeen {
					oldestKey = k
					oldestSeen = seen
					first = false
				}
			}
			if !first {
				delete(cl.ipBuckets, oldestKey)
			}
		}
	}
}

// IPBucketCount returns the current number of active per-IP rate-limit buckets.
func (cl *ConnLimiter) IPBucketCount() int {
	if cl == nil {
		return 0
	}
	cl.ipMu.RLock()
	n := len(cl.ipBuckets)
	cl.ipMu.RUnlock()
	return n
}

// PublishLimiterConfig configures per-client message publish rate limiting.
type PublishLimiterConfig struct {
	Rate  float64 // Max PUBLISH packets per second per client (0 for unlimited)
	Burst int64   // Burst capacity
}

// PublishLimiter controls message ingestion rates per client to prevent runaway devices or spammers.
type PublishLimiter struct {
	cfg     PublishLimiterConfig
	buckets sync.Map // clientID -> *TokenBucket
}

// NewPublishLimiter creates a new PublishLimiter.
func NewPublishLimiter(cfg PublishLimiterConfig) *PublishLimiter {
	return &PublishLimiter{
		cfg: cfg,
	}
}

// Allow checks if the given clientID is allowed to publish another message.
func (pl *PublishLimiter) Allow(clientID string) bool {
	if pl == nil || pl.cfg.Rate <= 0 {
		return true // Unlimited
	}

	bucketVal, ok := pl.buckets.Load(clientID)
	if !ok {
		bucket := NewTokenBucket(pl.cfg.Rate, pl.cfg.Burst)
		bucketVal, _ = pl.buckets.LoadOrStore(clientID, bucket)
	}

	return bucketVal.(*TokenBucket).Allow()
}

// Remove cleans up the limiter state when a client disconnects.
func (pl *PublishLimiter) Remove(clientID string) {
	if pl != nil {
		pl.buckets.Delete(clientID)
	}
}
