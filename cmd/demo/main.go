package main

import (
	"context"
	"io"
	"log"
	"net"
	"net/http"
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

	_ = gatewayAddr
	col.Close()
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
