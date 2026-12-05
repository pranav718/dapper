package dapper

import (
	"sync"
	"sync/atomic"
	"time"
)

type Collector struct {
	mu        sync.Mutex
	buf       []Span
	head      int
	tail      int
	count     int
	batchSize int
	interval  time.Duration
	sink      func([]Span)
	closed    bool

	dropped   atomic.Int64
	collected atomic.Int64
	notify    chan struct{}
	stop      chan struct{}
	done      chan struct{}
}

func NewCollector(capacity, batchSize int, flushInterval time.Duration, sink func([]Span)) *Collector {
	if capacity <= 0 {
		capacity = 1024
	}
	if batchSize <= 0 || batchSize > capacity {
		batchSize = min(64, capacity)
	}
	if flushInterval <= 0 {
		flushInterval = 50 * time.Millisecond
	}
	c := &Collector{
		buf:       make([]Span, capacity),
		batchSize: batchSize,
		interval:  flushInterval,
		sink:      sink,
		notify:    make(chan struct{}, 1),
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	go c.drainLoop()
	return c
}

func (c *Collector) drainLoop() {
	defer close(c.done)
	<-c.stop
}
