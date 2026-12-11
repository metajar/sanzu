package golden

import (
	"runtime"
	"sync"
	"testing"
	"time"
)

// BenchmarkPipeline pushes the golden input through the same real pipeline as TestGolden (shared
// setup: newPipeline, batchOf), in batches of 1000 (the production input batch size), with kafka
// metadata, and one processing thread per -cpu as in production (CONNECT_THREADS=-1: up to GOMAXPROCS
// batches in flight). One iteration = the whole input (~2,000 flows). For profiles:
//
//	go test ./golden/ -run '^$' -bench Pipeline -cpu 1,4 -cpuprofile cpu.out -memprofile mem.out
func BenchmarkPipeline(b *testing.B) {
	ins := readInputs(b)
	const size = 1000
	var batches [][]input
	for i := 0; i < len(ins); i += size {
		batches = append(batches, ins[i:min(i+size, len(ins))])
	}
	send, stop := newPipeline(b, "-1", nil)
	defer stop()
	conc := runtime.GOMAXPROCS(0)
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	for n := 0; n < b.N; n++ {
		// batches are built outside the timer's concern only in part: message construction is
		// part of the (cheap) input side, kept identical to the golden test.
		var wg sync.WaitGroup
		sem := make(chan struct{}, conc)
		for _, bt := range batches {
			wg.Add(1)
			sem <- struct{}{}
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				if err := send(batchOf(bt, true)); err != nil {
					b.Error(err)
				}
			}()
		}
		wg.Wait()
	}
	b.ReportMetric(float64(time.Since(start).Nanoseconds())/float64(b.N*len(ins)), "ns/flow")
}
