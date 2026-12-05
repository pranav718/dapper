# dapper

Small Go stdlib-only reference implementation of the client-side mechanics from Google's 2010 Dapper paper ("Dapper, a Large-Scale Distributed Systems Tracing Infrastructure"). Zero external dependencies.

## What is implemented

- **Core spans and context propagation (`span.go`)**: `Span` (`TraceID`, `SpanID`, `ParentSpanID`, `StartTime`, `Duration`, `Annotations`, `Sampled`), `StartSpan`, `Annotate`, `Finish`, and `Tracer`.
- **HTTP wire propagation (`span.go`)**: `Inject`, `Extract`, and `HTTPMiddleware` carrying `X-Dapper-Trace-Id`, `X-Dapper-Span-Id`, and `X-Dapper-Sampled` across `net/http` calls. Child spans inherit the root's `Sampled` decision so partial traces never happen.
- **Head-based and adaptive sampling (`sampler.go`)**: `UniformSampler` (`1/N` at root spans) and `AdaptiveSampler`, which tracks incoming root requests across a 10-bucket sliding window and scales the sampling probability toward a target spans/sec budget under spikes.
- **Non-blocking out-of-band collector (`collector.go`)**: fixed-capacity `Collector` ring buffer where `Push` drops spans and increments `Dropped` instead of stalling handlers when full, paired with a background drain goroutine and an in-memory `MemorySink`.
- **3-service local demo (`cmd/demo/main.go`)**: spins up `gateway -> auth -> inventory` over localhost `net/http`, sends a normal burst plus a 240-request spike, and prints an ASCII trace tree and summary stats.

## Intentionally out of scope

Everything on the collector storage, indexing, and query side is left out here because I am building that separately in `sabi`:

- No WAL, disk persistence, columnar segments, or compression
- No inverted indexes, Bloom filters, or query DSL
- No OTLP, Protobuf, or gRPC ingestion server
- No web dashboard, TUI, or trace-diffing engine

## Running

```sh
go test -race -count=1 ./...
go run ./cmd/demo
```

Example output:

```text
=== Sampled Trace Tree ===
Trace 3ccd6e01112cfccaf7b605dcf3454342 (4 spans)
+- gateway GET /checkout (3.01ms) [client=web]
   +- auth POST /verify (1.78ms) [token=ok]
      +- inventory POST /reserve (1.02ms)
         +- inventory.db.lock (1.02ms) [sku=widget-9]

=== Summary Stats ===
Total requests:   252 (12 normal + 240 spike)
Sampled traces:   53
Collected spans:  212
Dropped spans:    0
Adaptive rate:    normal=100.0% -> spike=6.0% -> recovered=100.0%
```
