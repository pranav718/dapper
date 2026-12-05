package dapper

import (
	"context"
	"net/http"
	"sync"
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
