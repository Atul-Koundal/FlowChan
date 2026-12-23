package benchmarks

// Comparison benchmarks used to produce the numbers in the README.
//
// Conventions:
//   - Every benchmark pushes b.N items through ONE run of the component, so
//     ns/op is the cost per item, not per run. Setup and teardown are
//     amortised away.
//   - Names are Benchmark<Group>_<Row>; scripts/benchtable.go groups rows by
//     <Group> and compares them against the row named "Baseline".
//   - Baselines are hand-written stdlib versions (goroutines, channels and a
//     WaitGroup) so the library's overhead is measured against what you would
//     otherwise write yourself.
//   - Run them with scripts/bench.sh.

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/Atul-Koundal/FlowChan/batch"
	"github.com/Atul-Koundal/FlowChan/pipeline"
	"github.com/Atul-Koundal/FlowChan/pool"
	"github.com/Atul-Koundal/FlowChan/result"
	"github.com/Atul-Koundal/FlowChan/retry"
	"github.com/Atul-Koundal/FlowChan/stream"
)

var benchWorkers = runtime.GOMAXPROCS(0)

// source streams n ints from a producer goroutine, so no b.N-sized slice or
// channel buffer is allocated inside the timed region.
func source(n int) <-chan int {
	ch := make(chan int, 256)
	go func() {
		defer close(ch)
		for i := 0; i < n; i++ {
			ch <- i
		}
	}()
	return ch
}

func reportItemsPerSec(b *testing.B) {
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "items/s")
}

// rawMap is the hand-written equivalent of stream.Map: N workers reading one
// channel and writing another, with no panic recovery or cancellation.
func rawMap(in <-chan int, workers int, fn func(int) int) <-chan int {
	out := make(chan int, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for v := range in {
				out <- fn(v)
			}
		}()
	}
	go func() {
		wg.Wait()
		close(out)
	}()
	return out
}

func identity(n int) int { return n }

func identityCtx(_ context.Context, n int) (int, error) { return n, nil }

// ---------------------------------------------------------------------------
// Overhead: trivial work, so this measures pure coordination cost per item.
// ---------------------------------------------------------------------------

func BenchmarkOverhead_Baseline(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for range rawMap(source(b.N), benchWorkers, identity) {
	}
}

func BenchmarkOverhead_StreamMap(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for range stream.Map(context.Background(), source(b.N), benchWorkers, identityCtx) {
	}
}

func BenchmarkOverhead_OrderedMap(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for range stream.OrderedMap(context.Background(), source(b.N), benchWorkers, identityCtx) {
	}
}

func BenchmarkOverhead_BackpressureMap(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for range stream.BackpressureMap(context.Background(), source(b.N), benchWorkers, identityCtx) {
	}
}

func BenchmarkOverhead_PipelineStage(b *testing.B) {
	b.ReportAllocs()
	st := pipeline.NewStage(benchWorkers, identityCtx)
	b.ResetTimer()
	for range st.Run(context.Background(), source(b.N)) {
	}
}

func BenchmarkOverhead_PipelineChain2Stages(b *testing.B) {
	b.ReportAllocs()
	p := pipeline.Chain(
		pipeline.NewStage(benchWorkers, identityCtx),
		pipeline.NewStage(benchWorkers, identityCtx),
	)
	b.ResetTimer()
	for range p.Run(context.Background(), source(b.N)) {
	}
}

// ---------------------------------------------------------------------------
// PoolThroughput: submit b.N no-op tasks and wait for all of them.
// ---------------------------------------------------------------------------

type nopTask struct{}

func (nopTask) Process() error { return nil }

func BenchmarkPoolThroughput_Baseline(b *testing.B) {
	b.ReportAllocs()
	tasks := make(chan pool.Task, benchWorkers*2)
	var wg sync.WaitGroup
	for i := 0; i < benchWorkers; i++ {
		go func() {
			for t := range tasks {
				_ = t.Process()
				wg.Done()
			}
		}()
	}
	var t pool.Task = nopTask{}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(1)
		tasks <- t
	}
	wg.Wait()
	b.StopTimer()
	close(tasks)
}

func BenchmarkPoolThroughput_WorkPool(b *testing.B) {
	b.ReportAllocs()
	wp := pool.NewWorkPool(benchWorkers)
	wp.Start(context.Background())
	var t pool.Task = nopTask{}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wp.Submit(t)
	}
	wp.Drain()
	b.StopTimer()
	wp.Stop()
}

// ---------------------------------------------------------------------------
// Latency: each item blocks for 1ms (a stand-in for a network or disk call).
// This is the realistic case: throughput should scale with workers and the
// library's overhead should disappear next to the work.
// ---------------------------------------------------------------------------

var latencyWorkers = []int{1, 4, 16, 64}

func sleepWork() { time.Sleep(time.Millisecond) }

type sleepTask struct{}

func (sleepTask) Process() error { sleepWork(); return nil }

func BenchmarkLatency_Baseline(b *testing.B) {
	for _, w := range latencyWorkers {
		b.Run(fmt.Sprintf("workers=%d", w), func(b *testing.B) {
			b.ResetTimer()
			for range rawMap(source(b.N), w, func(n int) int { sleepWork(); return n }) {
			}
			reportItemsPerSec(b)
		})
	}
}

func BenchmarkLatency_StreamMap(b *testing.B) {
	for _, w := range latencyWorkers {
		b.Run(fmt.Sprintf("workers=%d", w), func(b *testing.B) {
			fn := func(_ context.Context, n int) (int, error) { sleepWork(); return n, nil }
			b.ResetTimer()
			for range stream.Map(context.Background(), source(b.N), w, fn) {
			}
			reportItemsPerSec(b)
		})
	}
}

func BenchmarkLatency_WorkPool(b *testing.B) {
	for _, w := range latencyWorkers {
		b.Run(fmt.Sprintf("workers=%d", w), func(b *testing.B) {
			wp := pool.NewWorkPool(w)
			wp.Start(context.Background())
			var t pool.Task = sleepTask{}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				wp.Submit(t)
			}
			wp.Drain()
			reportItemsPerSec(b)
			b.StopTimer()
			wp.Stop()
		})
	}
}

// ---------------------------------------------------------------------------
// Ordering: uneven work (0.2ms to 1.6ms per item) at 16 workers. Shows what
// strict output order costs when some items are slower than their neighbours.
// ---------------------------------------------------------------------------

func variableWork(n int) { time.Sleep(time.Duration(n%8+1) * 200 * time.Microsecond) }

func BenchmarkOrdering_StreamMap(b *testing.B) {
	fn := func(_ context.Context, n int) (int, error) { variableWork(n); return n, nil }
	b.ResetTimer()
	for range stream.Map(context.Background(), source(b.N), 16, fn) {
	}
	reportItemsPerSec(b)
}

func BenchmarkOrdering_OrderedMap(b *testing.B) {
	fn := func(_ context.Context, n int) (int, error) { variableWork(n); return n, nil }
	b.ResetTimer()
	for range stream.OrderedMap(context.Background(), source(b.N), 16, fn) {
	}
	reportItemsPerSec(b)
}

// ---------------------------------------------------------------------------
// Safety: the per-call price of panic recovery, which every user callback in
// stream, pipeline, pool and retry goes through.
// ---------------------------------------------------------------------------

var sink int

func BenchmarkSafety_Baseline(b *testing.B) {
	b.ReportAllocs()
	fn := func(i int) (int, error) { return i, nil }
	for i := 0; i < b.N; i++ {
		v, _ := fn(i)
		sink += v
	}
}

func BenchmarkSafety_ResultCatch(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		v, _ := result.Catch(func() (int, error) { return i, nil })
		sink += v
	}
}

// ---------------------------------------------------------------------------
// RetryCost: the happy path, where the first attempt succeeds.
// ---------------------------------------------------------------------------

func BenchmarkRetryCost_Baseline(b *testing.B) {
	b.ReportAllocs()
	fn := func() error { return nil }
	for i := 0; i < b.N; i++ {
		_ = fn()
	}
}

func BenchmarkRetryCost_Do(b *testing.B) {
	b.ReportAllocs()
	ctx := context.Background()
	fn := func() error { return nil }
	for i := 0; i < b.N; i++ {
		_ = retry.Do(ctx, 3, retry.Fixed(0), fn)
	}
}

func BenchmarkRetryCost_Wrap(b *testing.B) {
	b.ReportAllocs()
	ctx := context.Background()
	wrapped := retry.Wrap(3, retry.Fixed(0), identityCtx)
	for i := 0; i < b.N; i++ {
		v, _ := wrapped(ctx, i)
		sink += v
	}
}

// ---------------------------------------------------------------------------
// BatchThroughput: b.N items grouped into batches of 100.
// ---------------------------------------------------------------------------

func BenchmarkBatchThroughput_Baseline(b *testing.B) {
	b.ReportAllocs()
	in := source(b.N)
	out := make(chan []int, 1)
	go func() {
		defer close(out)
		cur := make([]int, 0, 100)
		for v := range in {
			cur = append(cur, v)
			if len(cur) == 100 {
				out <- cur
				cur = make([]int, 0, 100)
			}
		}
		if len(cur) > 0 {
			out <- cur
		}
	}()
	b.ResetTimer()
	for range out {
	}
}

func BenchmarkBatchThroughput_Batcher(b *testing.B) {
	b.ReportAllocs()
	bt := batch.New[int](100, time.Hour)
	in := source(b.N)
	b.ResetTimer()
	for range bt.Run(context.Background(), in) {
	}
}

func BenchmarkBatchThroughput_RealtimeBatcher(b *testing.B) {
	b.ReportAllocs()
	bt := batch.NewRealtime[int](100, time.Hour)
	in := source(b.N)
	b.ResetTimer()
	for range bt.Run(context.Background(), in) {
	}
}
