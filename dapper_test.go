package dapper

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestStartSpanHierarchyAndAnnotations(t *testing.T) {
	ctx, root := StartSpan(context.Background(), "root")
	if root.TraceID == [16]byte{} || root.SpanID == [8]byte{} {
		t.Fatalf("expected non-zero root IDs, got trace=%x span=%x", root.TraceID, root.SpanID)
	}
	if root.ParentSpanID != [8]byte{} {
		t.Fatalf("expected zero parent on root span, got %x", root.ParentSpanID)
	}
	if !root.Sampled {
		t.Fatal("expected root span to default to sampled")
	}

	root.Annotate("cache miss")
	if len(root.Annotations) != 1 || root.Annotations[0].Value != "cache miss" {
		t.Fatalf("unexpected annotations: %+v", root.Annotations)
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			childCtx, child := StartSpan(ctx, "worker")
			defer child.Finish()
			if child.TraceID != root.TraceID {
				t.Errorf("child trace ID mismatch: got %x want %x", child.TraceID, root.TraceID)
			}
			if child.ParentSpanID != root.SpanID {
				t.Errorf("child parent ID mismatch: got %x want %x", child.ParentSpanID, root.SpanID)
			}
			if child.SpanID == root.SpanID {
				t.Error("child span ID collided with root")
			}
			if got, ok := SpanFromContext(childCtx); !ok || got != child {
				t.Errorf("SpanFromContext returned wrong span: %v, %v", got, ok)
			}
		}()
	}
	wg.Wait()

	time.Sleep(time.Millisecond)
	root.Finish()
	firstDuration := root.Duration
	if firstDuration <= 0 {
		t.Fatalf("expected positive duration, got %v", firstDuration)
	}
	root.Annotate("after finish")
	root.Finish()
	if root.Duration != firstDuration || len(root.Annotations) != 1 {
		t.Fatalf("expected Finish and post-finish Annotate to be idempotent")
	}
}

func TestChildSpanSamplingInheritance(t *testing.T) {
	for _, sampled := range []bool{true, false} {
		sc := SpanContext{
			TraceID: [16]byte{1, 2, 3, 4},
			SpanID:  [8]byte{9, 8, 7, 6},
			Sampled: sampled,
		}
		ctx := WithSpanContext(context.Background(), sc)
		childCtx, child := StartSpan(ctx, "remote-child")
		if child.TraceID != sc.TraceID || child.ParentSpanID != sc.SpanID || child.Sampled != sampled {
			t.Fatalf("remote child failed to inherit context: got %+v want %+v", child, sc)
		}

		child.Annotate("ignored when unsampled")
		if sampled && len(child.Annotations) != 1 {
			t.Fatal("expected sampled span to keep annotation")
		}
		if !sampled && len(child.Annotations) != 0 {
			t.Fatal("expected unsampled span to skip annotation")
		}

		_, grandChild := StartSpan(childCtx, "grandchild")
		if grandChild.TraceID != sc.TraceID || grandChild.ParentSpanID != child.SpanID || grandChild.Sampled != sampled {
			t.Fatalf("grandchild failed to inherit sampling: got %+v", grandChild)
		}
		grandChild.Finish()
		child.Finish()
	}
}

func TestHTTPHeaderRoundTrip(t *testing.T) {
	for _, sampled := range []bool{true, false} {
		orig := SpanContext{
			TraceID: [16]byte{0xaa, 0xbb, 0xcc, 0xdd, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12},
			SpanID:  [8]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88},
			Sampled: sampled,
		}
		h := make(http.Header)
		Inject(WithSpanContext(context.Background(), orig), h)

		got, ok := Extract(h)
		if !ok {
			t.Fatalf("Extract failed for headers %v", h)
		}
		if got != orig {
			t.Fatalf("round-trip mismatch: got %+v want %+v", got, orig)
		}
	}

	invalidHeaders := []http.Header{
		nil,
		{},
		{HeaderTraceID: {"bad"}, HeaderSpanID: {"0102030405060708"}, HeaderSampled: {"1"}},
		{HeaderTraceID: {"00000000000000000000000000000000"}, HeaderSpanID: {"0102030405060708"}, HeaderSampled: {"1"}},
		{HeaderTraceID: {"0102030405060708090a0b0c0d0e0f10"}, HeaderSpanID: {"0000000000000000"}, HeaderSampled: {"1"}},
		{HeaderTraceID: {"0102030405060708090a0b0c0d0e0f10"}, HeaderSpanID: {"0102030405060708"}, HeaderSampled: {"maybe"}},
	}
	for i, h := range invalidHeaders {
		if _, ok := Extract(h); ok {
			t.Fatalf("case %d: expected Extract to reject invalid headers %v", i, h)
		}
	}
}

func TestHTTPMiddlewarePropagation(t *testing.T) {
	var downstream Span
	srv := httptest.NewServer(HTTPMiddleware("auth", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s, ok := SpanFromContext(r.Context())
		if !ok {
			t.Error("expected span in handler context")
			return
		}
		downstream = *s
		w.WriteHeader(http.StatusOK)
	})))
	defer srv.Close()

	clientCtx := WithSpanContext(context.Background(), SpanContext{
		TraceID: [16]byte{0x10, 0x20, 0x30, 0x40},
		SpanID:  [8]byte{0x01, 0x02, 0x03, 0x04},
		Sampled: false,
	})
	ctx, caller := StartSpan(clientCtx, "gateway GET /check")
	defer caller.Finish()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/verify", nil)
	if err != nil {
		t.Fatal(err)
	}
	Inject(ctx, req.Header)

	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	if downstream.TraceID != caller.TraceID {
		t.Fatalf("downstream trace ID mismatch: got %x want %x", downstream.TraceID, caller.TraceID)
	}
	if downstream.ParentSpanID != caller.SpanID {
		t.Fatalf("downstream parent ID mismatch: got %x want %x", downstream.ParentSpanID, caller.SpanID)
	}
	if downstream.Sampled {
		t.Fatal("expected downstream span to inherit Sampled=false")
	}
	if downstream.Name != "auth GET /verify" {
		t.Fatalf("unexpected downstream span name: %q", downstream.Name)
	}
}

func TestUniformSampler(t *testing.T) {
	never := NewUniformSampler(0)
	always := NewUniformSampler(1)
	for i := 0; i < 50; i++ {
		if never.ShouldSample() {
			t.Fatal("expected NewUniformSampler(0) never to sample")
		}
		if !always.ShouldSample() {
			t.Fatal("expected NewUniformSampler(1) always to sample")
		}
	}

	quarter := NewUniformSampler(4)
	sampled := 0
	for i := 0; i < 2000; i++ {
		if quarter.ShouldSample() {
			sampled++
		}
	}
	if sampled < 350 || sampled > 650 {
		t.Fatalf("expected ~500 sampled out of 2000 for 1-in-4, got %d", sampled)
	}
}

func TestTracerHeadSamplingInheritance(t *testing.T) {
	for _, rootOn := range []bool{false, true} {
		rootN, downstreamN := 0, 1
		if rootOn {
			rootN, downstreamN = 1, 0
		}
		rootTracer := &Tracer{Sampler: NewUniformSampler(rootN)}
		downstreamTracer := &Tracer{Sampler: NewUniformSampler(downstreamN)}

		var downstreamSampled bool
		srv := httptest.NewServer(downstreamTracer.HTTPMiddleware("inventory", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s, ok := SpanFromContext(r.Context())
			if !ok {
				t.Error("expected span in downstream context")
				return
			}
			downstreamSampled = s.Sampled
			w.WriteHeader(http.StatusOK)
		})))

		ctx, root := rootTracer.StartSpan(context.Background(), "gateway")
		_, localChild := StartSpan(ctx, "gateway.validate")
		if root.Sampled != rootOn || localChild.Sampled != rootOn {
			t.Fatalf("local span mismatch: root=%v child=%v want=%v", root.Sampled, localChild.Sampled, rootOn)
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/reserve", nil)
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}
		Inject(ctx, req.Header)
		resp, err := srv.Client().Do(req)
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}
		resp.Body.Close()
		srv.Close()

		if downstreamSampled != rootOn {
			t.Fatalf("downstream re-sampled instead of inheriting root=%v", rootOn)
		}
		localChild.Finish()
		root.Finish()
	}
}

func TestAdaptiveSamplerThrottling(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s := NewAdaptiveSampler(50, time.Second)
	s.now = func() time.Time { return now }
	s.startTime = now

	for i := 0; i < 20; i++ {
		s.ShouldSample()
		now = now.Add(40 * time.Millisecond)
	}
	if s.Rate() != 1.0 {
		t.Fatalf("expected full rate under budget, got %.4f", s.Rate())
	}

	for i := 0; i < 500; i++ {
		s.ShouldSample()
		now = now.Add(2 * time.Millisecond)
	}
	if r := s.Rate(); r >= 0.25 {
		t.Fatalf("expected throttled rate under 500 req/s spike, got %.4f", r)
	}

	now = now.Add(1200 * time.Millisecond)
	if r := s.Rate(); r != 1.0 {
		t.Fatalf("expected rate recovery after quiet window, got %.4f", r)
	}

	live := NewAdaptiveSampler(50, 200*time.Millisecond)
	var sampled atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 250; i++ {
				if live.ShouldSample() {
					sampled.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if r := live.Rate(); r >= 0.25 {
		t.Fatalf("expected concurrent burst to throttle rate, got %.4f", r)
	}
	if n := sampled.Load(); n >= 400 {
		t.Fatalf("expected adaptive sampler to keep burst far below 2000, sampled %d", n)
	}
}

func TestRingCollectorNonBlockingDrops(t *testing.T) {
	started := make(chan struct{})
	gate := make(chan struct{})
	var once sync.Once
	var sink MemorySink

	col := NewCollector(8, 2, 10*time.Millisecond, func(batch []Span) {
		once.Do(func() {
			close(started)
			<-gate
		})
		sink.Record(batch)
	})

	col.Push(Span{Name: "warm-1"})
	col.Push(Span{Name: "warm-2"})
	<-started

	donePush := make(chan struct{})
	go func() {
		defer close(donePush)
		for i := 0; i < 20; i++ {
			col.Push(Span{Name: "burst"})
		}
	}()

	select {
	case <-donePush:
	case <-time.After(time.Second):
		close(gate)
		t.Fatal("Push blocked while sink was stalled")
	}

	if got := col.Dropped(); got != 12 {
		close(gate)
		t.Fatalf("expected 12 dropped spans while buffer full, got %d", got)
	}

	close(gate)
	col.Close()
	col.Close()

	if col.Push(Span{Name: "after-close"}) {
		t.Fatal("expected Push after Close to return false")
	}
	if got := col.Dropped(); got != 13 {
		t.Fatalf("expected Dropped=13 after post-close push, got %d", got)
	}
	if got := col.Collected(); got != 10 {
		t.Fatalf("expected Collected=10 (2 initial + 8 buffered), got %d", got)
	}
	if len(sink.Spans()) != 10 {
		t.Fatalf("expected 10 spans in sink, got %d", len(sink.Spans()))
	}
}

func TestCollectorEndToEndWithTracer(t *testing.T) {
	var sink MemorySink
	col := NewCollector(64, 4, 10*time.Millisecond, sink.Record)
	sampledTracer := &Tracer{Sampler: NewUniformSampler(1), Collector: col}
	unsampledTracer := &Tracer{Sampler: NewUniformSampler(0), Collector: col}

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, root := sampledTracer.StartSpan(context.Background(), "root-on")
			_, child := StartSpan(ctx, "child-on")
			child.Annotate("ok")
			child.Finish()
			root.Finish()

			uctx, uroot := unsampledTracer.StartSpan(context.Background(), "root-off")
			_, uchild := StartSpan(uctx, "child-off")
			uchild.Finish()
			uroot.Finish()
		}()
	}
	wg.Wait()
	col.Close()

	spans := sink.Spans()
	if len(spans) != 12 {
		t.Fatalf("expected 12 sampled spans (6 roots + 6 children), got %d", len(spans))
	}
	for _, sp := range spans {
		if !sp.Sampled {
			t.Fatalf("unexpected unsampled span collected: %+v", sp)
		}
	}
}
