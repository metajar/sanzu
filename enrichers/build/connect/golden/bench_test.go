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
// batches in flight), once per form of the hot path (sub-benchmarks bloblang and native). One
// iteration = the whole input (~2,000 flows). fallback/flow = share of records the native form
// handed to flow_bloblang (the input's malformed records). For profiles:
//
//	go test ./golden/ -run '^$' -bench Pipeline/native -cpu 1,4 -cpuprofile cpu.out -memprofile mem.out
func BenchmarkPipeline(b *testing.B) {
	for _, mode := range modes {
		b.Run(mode, func(b *testing.B) { benchPipeline(b, mode) })
	}
}

func benchPipeline(b *testing.B, mode string) {
	ins := readInputs(b)
	const size = 1000
	var batches [][]input
	for i := 0; i < len(ins); i += size {
		batches = append(batches, ins[i:min(i+size, len(ins))])
	}
	send, stop, m := newPipeline(b, "-1", mode, nil)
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
	fb := 0
	for _, n := range fallbacks(m.snapshot()) {
		fb += n
	}
	b.ReportMetric(float64(fb)/float64(b.N*len(ins)), "fallback/flow")
}
