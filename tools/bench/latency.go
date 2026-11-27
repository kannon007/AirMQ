package main

import (
	"math/rand/v2"
	"sort"
	"sync"
	"time"
)

// LatencyRecorder tracks and calculates latency percentiles using unbiased Algorithm R reservoir sampling.
type LatencyRecorder struct {
	mu        sync.Mutex
	samples   []time.Duration
	maxSize   int
	totalSeen int64
	rng       *rand.Rand
}

func NewLatencyRecorder(maxSamples int) *LatencyRecorder {
	if maxSamples <= 0 {
		maxSamples = 100000
	}
	seed := uint64(time.Now().UnixNano())
	return &LatencyRecorder{
		samples: make([]time.Duration, 0, maxSamples),
		maxSize: maxSamples,
		rng:     rand.New(rand.NewPCG(seed, 0x9e3779b97f4a7c15)),
	}
}

func (lr *LatencyRecorder) Record(d time.Duration) {
	lr.mu.Lock()
	lr.totalSeen++
	if len(lr.samples) < lr.maxSize {
		lr.samples = append(lr.samples, d)
	} else {
		j := lr.rng.Int64N(lr.totalSeen)
		if j < int64(lr.maxSize) {
			lr.samples[j] = d
		}
	}
	lr.mu.Unlock()
}

type LatencyStats struct {
	Count int
	Min   time.Duration
	P50   time.Duration
	P90   time.Duration
	P99   time.Duration
	Max   time.Duration
}

func (lr *LatencyRecorder) Snapshot() LatencyStats {
	lr.mu.Lock()
	n := len(lr.samples)
	if n == 0 {
		lr.mu.Unlock()
		return LatencyStats{}
	}

	cpy := make([]time.Duration, n)
	copy(cpy, lr.samples)
	lr.mu.Unlock()

	sort.Slice(cpy, func(i, j int) bool {
		return cpy[i] < cpy[j]
	})

	return LatencyStats{
		Count: n,
		Min:   cpy[0],
		P50:   cpy[n*50/100],
		P90:   cpy[n*90/100],
		P99:   cpy[n*99/100],
		Max:   cpy[n-1],
	}
}
