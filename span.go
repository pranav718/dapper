package dapper

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"math/rand/v2"
	"net/http"
	"slices"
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

type ctxKey uint8

const (
	spanKey ctxKey = iota + 1
	spanCtxKey
	tracerKey
)

type Tracer struct {
	Sampler   Sampler
	Collector *Collector
}

func WithTracer(ctx context.Context, t *Tracer) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, tracerKey, t)
}

func (t *Tracer) StartSpan(ctx context.Context, name string) (context.Context, *Span) {
	if t != nil {
		ctx = WithTracer(ctx, t)
	}
	return StartSpan(ctx, name)
}

func (t *Tracer) HTTPMiddleware(service string, next http.Handler) http.Handler {
	h := HTTPMiddleware(service, next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if t != nil {
			ctx = WithTracer(ctx, t)
		}
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}

func WithSpanContext(ctx context.Context, sc SpanContext) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = context.WithValue(ctx, spanKey, (*Span)(nil))
	return context.WithValue(ctx, spanCtxKey, sc)
}

func SpanContextFromContext(ctx context.Context) (SpanContext, bool) {
	if ctx == nil {
		return SpanContext{}, false
	}
	if s, ok := ctx.Value(spanKey).(*Span); ok && s != nil {
		return SpanContext{TraceID: s.TraceID, SpanID: s.SpanID, Sampled: s.Sampled}, true
	}
	sc, ok := ctx.Value(spanCtxKey).(SpanContext)
	return sc, ok
}

func SpanFromContext(ctx context.Context) (*Span, bool) {
	if ctx == nil {
		return nil, false
	}
	s, ok := ctx.Value(spanKey).(*Span)
	return s, ok && s != nil
}

func StartSpan(ctx context.Context, name string) (context.Context, *Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	s := &Span{
		SpanID:    newSpanID(),
		Name:      name,
		StartTime: time.Now(),
	}
	t, _ := ctx.Value(tracerKey).(*Tracer)
	// Head-based sampling: child spans obey the parent's decision to prevent partial traces.
	if parent, ok := SpanContextFromContext(ctx); ok {
		s.TraceID = parent.TraceID
		s.ParentSpanID = parent.SpanID
		s.Sampled = parent.Sampled
	} else {
		s.TraceID = newTraceID()
		s.Sampled = true
		if t != nil && t.Sampler != nil {
			s.Sampled = t.Sampler.ShouldSample()
		}
	}
	if t != nil && t.Collector != nil {
		col := t.Collector
		s.onFinish = func(sp Span) { col.Push(sp) }
	}
	return context.WithValue(ctx, spanKey, s), s
}

func (s *Span) Annotate(value string) {
	if s == nil || !s.Sampled || s.finished {
		return
	}
	s.Annotations = append(s.Annotations, Annotation{
		Timestamp: time.Now(),
		Value:     value,
	})
}

func (s *Span) Finish() {
	if s == nil || s.finished {
		return
	}
	s.finished = true
	s.Duration = time.Since(s.StartTime)
	if s.Sampled && s.onFinish != nil {
		snap := *s
		snap.Annotations = slices.Clone(s.Annotations)
		snap.onFinish = nil
		s.onFinish(snap)
	}
}

func Inject(ctx context.Context, h http.Header) {
	if h == nil {
		return
	}
	sc, ok := SpanContextFromContext(ctx)
	if !ok {
		return
	}
	h.Set(HeaderTraceID, hex.EncodeToString(sc.TraceID[:]))
	h.Set(HeaderSpanID, hex.EncodeToString(sc.SpanID[:]))
	if sc.Sampled {
		h.Set(HeaderSampled, "1")
	} else {
		h.Set(HeaderSampled, "0")
	}
}

func Extract(h http.Header) (SpanContext, bool) {
	if h == nil {
		return SpanContext{}, false
	}
	var sc SpanContext
	if !decodeHexID(h.Get(HeaderTraceID), sc.TraceID[:]) || sc.TraceID == [16]byte{} {
		return SpanContext{}, false
	}
	if !decodeHexID(h.Get(HeaderSpanID), sc.SpanID[:]) || sc.SpanID == [8]byte{} {
		return SpanContext{}, false
	}
	switch h.Get(HeaderSampled) {
	case "1", "true":
		sc.Sampled = true
	case "0", "false":
		sc.Sampled = false
	default:
		return SpanContext{}, false
	}
	return sc, true
}

func HTTPMiddleware(service string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if sc, ok := Extract(r.Header); ok {
			ctx = WithSpanContext(ctx, sc)
		}
		name := r.Method + " " + r.URL.Path
		if service != "" {
			name = service + " " + name
		}
		ctx, span := StartSpan(ctx, name)
		defer span.Finish()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func decodeHexID(raw string, dst []byte) bool {
	if len(raw) != len(dst)*2 {
		return false
	}
	_, err := hex.Decode(dst, []byte(raw))
	return err == nil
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
