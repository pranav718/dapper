package dapper

import (
	"encoding/binary"
	"math/rand/v2"
	"time"
)

const (
	HeaderTraceID = "X-Dapper-Trace-Id"
	HeaderSpanID  = "X-Dapper-Span-Id"
	HeaderSampled = "X-Dapper-Sampled"
)

type Annotation struct {
	Timestamp time.Time
	Value     string
}

type Span struct {
	TraceID      [16]byte
	SpanID       [8]byte
	ParentSpanID [8]byte
	Name         string
	StartTime    time.Time
	Duration     time.Duration
	Annotations  []Annotation
	Sampled      bool

	finished bool
	onFinish func(Span)
}

type SpanContext struct {
	TraceID [16]byte
	SpanID  [8]byte
	Sampled bool
}

func newTraceID() [16]byte {
	var id [16]byte
	for id == [16]byte{} {
		binary.BigEndian.PutUint64(id[:8], rand.Uint64())
		binary.BigEndian.PutUint64(id[8:], rand.Uint64())
	}
	return id
}

func newSpanID() [8]byte {
	var id [8]byte
	for id == [8]byte{} {
		binary.BigEndian.PutUint64(id[:], rand.Uint64())
	}
	return id
}
