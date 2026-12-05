package dapper

import (
	"math/rand/v2"
	"sync"
	"time"
)

type Sampler interface {
	ShouldSample() bool
}

type UniformSampler struct {
	everyN int
}

func NewUniformSampler(everyN int) *UniformSampler {
	return &UniformSampler{everyN: everyN}
}

func (s *UniformSampler) ShouldSample() bool {
	if s == nil || s.everyN <= 0 {
		return false
	}
	if s.everyN == 1 {
		return true
	}
	return rand.IntN(s.everyN) == 0
}

type AdaptiveSampler struct {
	mu           sync.Mutex
	targetPerSec float64
	window       time.Duration
	bucketDur    time.Duration
	buckets      []int64
	total        int64
	startTime    time.Time
	lastTick     int64
	rate         float64
	now          func() time.Time
}

func NewAdaptiveSampler(targetPerSec float64, window time.Duration) *AdaptiveSampler {
	if window <= 0 {
		window = time.Second
	}
	const numBuckets = 10
	bucketDur := max(window/numBuckets, time.Millisecond)
	window = bucketDur * numBuckets
	rate := 1.0
	if targetPerSec <= 0 {
		rate = 0
	}
	return &AdaptiveSampler{
		targetPerSec: targetPerSec,
		window:       window,
		bucketDur:    bucketDur,
		buckets:      make([]int64, numBuckets),
		startTime:    time.Now(),
		rate:         rate,
		now:          time.Now,
	}
}

func (s *AdaptiveSampler) ShouldSample() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	t := s.now()
	s.advanceLocked(t)
	s.buckets[s.lastTick%int64(len(s.buckets))]++
	s.total++
	s.updateRateLocked(t)
	rate := s.rate
	s.mu.Unlock()

	return rate >= 1.0 || (rate > 0 && rand.Float64() < rate)
}

func (s *AdaptiveSampler) Rate() float64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.now()
	s.advanceLocked(t)
	s.updateRateLocked(t)
	return s.rate
}

func (s *AdaptiveSampler) advanceLocked(t time.Time) {
	tick := int64(t.Sub(s.startTime) / s.bucketDur)
	if tick <= s.lastTick {
		return
	}
	n := int64(len(s.buckets))
	delta := tick - s.lastTick
	if delta >= n {
		clear(s.buckets)
		s.total = 0
	} else {
		for i := int64(1); i <= delta; i++ {
			idx := (s.lastTick + i) % n
			s.total -= s.buckets[idx]
			s.buckets[idx] = 0
		}
	}
	s.lastTick = tick
}

func (s *AdaptiveSampler) updateRateLocked(t time.Time) {
	if s.targetPerSec <= 0 {
		s.rate = 0
		return
	}
	if s.total <= 0 {
		s.rate = 1.0
		return
	}
	elapsed := min(max(t.Sub(s.startTime), s.bucketDur), s.window)
	// Scale sampling probability inversely with sliding-window request rate to stay near budget.
	reqPerSec := float64(s.total) / elapsed.Seconds()
	s.rate = min(max(s.targetPerSec/reqPerSec, 1e-4), 1.0)
}
