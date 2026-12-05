package dapper

import (
	"slices"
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

func (c *Collector) Push(s Span) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	if c.closed || c.count == len(c.buf) {
		c.mu.Unlock()
		c.dropped.Add(1)
		return false
	}
	c.buf[c.tail] = s
	c.tail = (c.tail + 1) % len(c.buf)
	c.count++
	wake := c.count >= c.batchSize
	c.mu.Unlock()

	if wake {
		select {
		case c.notify <- struct{}{}:
		default:
		}
	}
	return true
}

func (c *Collector) Dropped() int64 {
	if c == nil {
		return 0
	}
	return c.dropped.Load()
}

func (c *Collector) Collected() int64 {
	if c == nil {
		return 0
	}
	return c.collected.Load()
}

func (c *Collector) Close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	alreadyClosed := c.closed
	c.closed = true
	c.mu.Unlock()

	if !alreadyClosed {
		close(c.stop)
	}
	<-c.done
}

func (c *Collector) drainLoop() {
	defer close(c.done)
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.notify:
			c.flushAll()
		case <-ticker.C:
			c.flushAll()
		case <-c.stop:
			c.flushAll()
			return
		}
	}
}

func (c *Collector) flushAll() {
	for {
		batch := c.popBatch()
		if len(batch) == 0 {
			return
		}
		if c.sink != nil {
			c.sink(batch)
		}
		c.collected.Add(int64(len(batch)))
	}
}

func (c *Collector) popBatch() []Span {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.count == 0 {
		return nil
	}
	n := min(c.count, c.batchSize)
	batch := make([]Span, n)
	for i := 0; i < n; i++ {
		batch[i] = c.buf[c.head]
		c.buf[c.head] = Span{}
		c.head = (c.head + 1) % len(c.buf)
	}
	c.count -= n
	return batch
}

type MemorySink struct {
	mu    sync.Mutex
	spans []Span
}

func (m *MemorySink) Record(batch []Span) {
	m.mu.Lock()
	m.spans = append(m.spans, batch...)
	m.mu.Unlock()
}

func (m *MemorySink) Spans() []Span {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.spans)
}
