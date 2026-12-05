package dapper

import (
	"context"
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
