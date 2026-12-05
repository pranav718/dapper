package dapper

import "time"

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
