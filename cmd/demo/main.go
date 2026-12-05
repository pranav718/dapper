package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	dapper "github.com/pranav718/dapple-implementation"
)

func main() {
	var sink dapper.MemorySink
	col := dapper.NewCollector(512, 16, 20*time.Millisecond, sink.Record)
	sampler := dapper.NewAdaptiveSampler(30, 500*time.Millisecond)

	client := &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: 64},
		Timeout:   5 * time.Second,
	}

	inventoryAddr, stopInventory := startService("inventory", &dapper.Tracer{Collector: col}, func(w http.ResponseWriter, r *http.Request) {
		_, dbSpan := dapper.StartSpan(r.Context(), "inventory.db.lock")
		dbSpan.Annotate("sku=widget-9")
		time.Sleep(time.Millisecond)
		dbSpan.Finish()
		w.WriteHeader(http.StatusOK)
	})
	defer stopInventory()

	authAddr, stopAuth := startService("auth", &dapper.Tracer{Collector: col},
		forwardHandler("token=ok", "http://"+inventoryAddr+"/reserve", client))
	defer stopAuth()

	gatewayAddr, stopGateway := startService("gateway", &dapper.Tracer{Sampler: sampler, Collector: col},
		forwardHandler("client=web", "http://"+authAddr+"/verify", client))
	defer stopGateway()

	gatewayURL := "http://" + gatewayAddr + "/checkout"

	const normalReqs = 12
	for i := 0; i < normalReqs; i++ {
		if err := callHTTP(context.Background(), client, http.MethodGet, gatewayURL); err != nil {
			log.Printf("request failed: %v", err)
		}
		time.Sleep(40 * time.Millisecond)
	}
	normalRate := sampler.Rate()

	const spikeReqs = 240
	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < spikeReqs/12; i++ {
				if err := callHTTP(context.Background(), client, http.MethodGet, gatewayURL); err != nil {
					log.Printf("request failed: %v", err)
				}
			}
		}()
	}
	wg.Wait()
	spikeRate := sampler.Rate()

	time.Sleep(550 * time.Millisecond)
	recoveredRate := sampler.Rate()
	col.Close()

	spans := sink.Spans()
	traces := groupTraces(spans)
	fmt.Println("=== Sampled Trace Tree ===")
	printSampleTrace(traces)

	fmt.Println("\n=== Summary Stats ===")
	fmt.Printf("Total requests:   %d (%d normal + %d spike)\n", normalReqs+spikeReqs, normalReqs, spikeReqs)
	fmt.Printf("Sampled traces:   %d\n", len(traces))
	fmt.Printf("Collected spans:  %d\n", col.Collected())
	fmt.Printf("Dropped spans:    %d\n", col.Dropped())
	fmt.Printf("Adaptive rate:    normal=%.1f%% -> spike=%.1f%% -> recovered=%.1f%%\n",
		normalRate*100, spikeRate*100, recoveredRate*100)
}

func startService(name string, tracer *dapper.Tracer, fn http.HandlerFunc) (string, func()) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{Handler: tracer.HTTPMiddleware(name, fn)}
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Printf("%s server error: %v", name, err)
		}
	}()
	return ln.Addr().String(), func() { _ = srv.Shutdown(context.Background()) }
}

func forwardHandler(note, nextURL string, client *http.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s, ok := dapper.SpanFromContext(r.Context()); ok && note != "" {
			s.Annotate(note)
		}
		if err := callHTTP(r.Context(), client, http.MethodPost, nextURL); err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

func callHTTP(ctx context.Context, client *http.Client, method, url string) error {
	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		return err
	}
	dapper.Inject(ctx, req.Header)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return nil
}

func groupTraces(spans []dapper.Span) map[[16]byte][]dapper.Span {
	traces := make(map[[16]byte][]dapper.Span)
	for _, s := range spans {
		traces[s.TraceID] = append(traces[s.TraceID], s)
	}
	return traces
}

func printSampleTrace(traces map[[16]byte][]dapper.Span) {
	for id, spans := range traces {
		if len(spans) < 4 {
			continue
		}
		children := make(map[[8]byte][]dapper.Span)
		for _, s := range spans {
			children[s.ParentSpanID] = append(children[s.ParentSpanID], s)
		}
		for k := range children {
			slices.SortFunc(children[k], func(a, b dapper.Span) int {
				return a.StartTime.Compare(b.StartTime)
			})
		}
		fmt.Printf("Trace %s (%d spans)\n", hex.EncodeToString(id[:]), len(spans))
		printNode(children, [8]byte{}, "")
		return
	}
	fmt.Println("(no complete trace captured)")
}

func printNode(children map[[8]byte][]dapper.Span, parentID [8]byte, indent string) {
	list := children[parentID]
	for i, sp := range list {
		last := i == len(list)-1
		branch, nextIndent := "|- ", indent+"|  "
		if last {
			branch, nextIndent = "+- ", indent+"   "
		}
		notes := ""
		if len(sp.Annotations) > 0 {
			vals := make([]string, len(sp.Annotations))
			for j, a := range sp.Annotations {
				vals[j] = a.Value
			}
			notes = " [" + strings.Join(vals, ", ") + "]"
		}
		fmt.Printf("%s%s%s (%s)%s\n", indent, branch, sp.Name, sp.Duration.Round(10*time.Microsecond), notes)
		printNode(children, sp.SpanID, nextIndent)
	}
}
