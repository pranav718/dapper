package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"time"

	dapper "github.com/pranav718/dapple-implementation"
)

func main() {
	var sink dapper.MemorySink
	col := dapper.NewCollector(512, 16, 20*time.Millisecond, sink.Record)
	defer col.Close()
	_ = dapper.NewAdaptiveSampler(30, 500*time.Millisecond)
	_ = &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: 64},
		Timeout:   5 * time.Second,
	}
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
