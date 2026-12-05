package main

import (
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
