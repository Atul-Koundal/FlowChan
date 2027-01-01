<div align="center">
  <img src="./assets/logo.png" alt="FlowChan Logo" width="150"/>

  <h1>FlowChan</h1>

  <p><strong>Go Concurrency Toolkit</strong></p>

  <p>
    Simplify concurrency. Compose pipelines.
    Handle failures gracefully.
  </p>

  <p>
    <a href="https://pkg.go.dev/github.com/Atul-Koundal/FlowChan">
      <img src="https://pkg.go.dev/badge/github.com/Atul-Koundal/FlowChan.svg" alt="Go Reference">
    </a>
    <img src="https://img.shields.io/badge/Go-00ADD8?logo=go&logoColor=white" alt="Go">
    <img src="https://img.shields.io/badge/License-MIT-green" alt="MIT License">
  </p>
</div>

```bash
go get github.com/Atul-Koundal/FlowChan
```


## Goals

**Make common concurrency tasks easier.**
FlowChan provides a clean and safe way to solve common concurrency problems: parallel job execution, stream processing, batching, retries. It removes boilerplate and abstracts away the complexity of goroutine lifecycle, channel management, and error propagation. Developers retain full control over the concurrency level of every operation.

**Make concurrent code composable.**
Most functions in the library take Go channels as inputs and return new transformed channels as outputs. This allows them to be chained together to build pipelines from simpler parts, similar to Unix pipes. Concurrent programs become clear sequences of reusable operations.

**Centralize error handling.**
Errors are carried through the pipeline automatically via the `Result[T]` type and can be handled in a single place at the end. Every value and its error travel together, nothing is silently dropped.

**Support heterogeneous work.**
Unlike stream-only libraries, FlowChan includes a task pool that runs different types of work concurrently through a common `Task` interface. Email sending, image resizing, and report generation can all run in the same pool without any shared type.

**Handle real-world failure.**
FlowChan includes retry strategies with fixed, exponential, and exponential-with-jitter backoff built in. Operations that fail temporarily can recover automatically without crashing the pipeline. A should-retry predicate lets callers distinguish permanent errors from transient ones.

**Shut down gracefully.**
The termination package lets you signal shutdown and wait for all in-flight work to drain before the program exits. No goroutines are cut off mid-execution.

**Keep it lightweight.**
FlowChan has no external runtime dependencies. It operates entirely on standard Go channels and goroutines; the test suite uses `go.uber.org/goleak` to check for goroutine leaks.

## Quick Start

Fetch users from an API, activate them, and save the changes back. Each step runs concurrently with independent worker counts.

```go
func main() {
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    ids := make(chan int, 10)
    go func() {
        defer close(ids)
        for i := 1; i <= 10; i++ {
            ids <- i
        }
    }()

    // fetch users concurrently - 3 workers
    stage1 := pipeline.NewStage(3, func(ctx context.Context, id int) (*User, error) {
        return api.GetUser(ctx, id)
    })

    // activate users concurrently - 2 workers
    stage2 := pipeline.NewStage(2, func(ctx context.Context, u *User) (*User, error) {
        u.IsActive = true
        return u, api.SaveUser(ctx, u)
    })

    p := pipeline.Chain(stage1, stage2)
    for r := range p.Run(ctx, ids) {
        if r.IsErr() {
            fmt.Println("error:", r.Err)
            continue
        }
        fmt.Println("saved user:", r.Value.ID)
    }
}
```

## Worker Pool

Run different types of tasks concurrently. Any struct implementing `Process() error` is a task. The pool does not care what the work actually is.

```go
type EmailTask struct{ To, Subject string }

func (t *EmailTask) Process() error {
    return sendEmail(t.To, t.Subject)
}

type ResizeTask struct {
    File string
    W, H int
}

func (t *ResizeTask) Process() error {
    return resizeImage(t.File, t.W, t.H)
}

wp := pool.NewWorkPool(3)
wp.Start(ctx)

wp.Submit(&EmailTask{To: "alice@example.com", Subject: "Welcome"})
wp.Submit(&ResizeTask{File: "photo.jpg", W: 800, H: 600})

wp.Drain()
errs := wp.Stop()
```

### Retries

Tasks that fail temporarily are retried automatically before being counted as errors.

```go
wp := pool.NewWorkPool(3, pool.WithRetries(3))
```

The task runs up to 4 times total (1 original + 3 retries). If it succeeds on any attempt, no error is recorded.

### Pool Metrics

Attach a metrics collector to observe throughput and failures in real time.

```go
m := pool.NewMetrics()
wp := pool.NewWorkPool(5, pool.WithMetrics(m))
wp.Start(ctx)

go func() {
    for range time.Tick(time.Second) {
        snap := m.Snapshot()
        fmt.Printf("processed=%d failed=%d active=%d\n",
            snap.Processed, snap.Failed, snap.Active)
    }
}()
```

### Rate Limiting

Cap how many tasks are accepted per second across all workers.

```go
wp := pool.NewWorkPool(5, pool.WithRateLimit(10)) // max 10 tasks/sec
```

## Batching

Group items into batches before processing. Reduces database queries and API calls significantly.

```go
b := batch.New[int](5, 500*time.Millisecond)

for r := range b.Run(ctx, ids) {
    if r.IsErr() {
        fmt.Println("error:", r.Err)
        continue
    }
    db.BulkInsert(r.Value) // [1 2 3 4 5], [6 7 8 9 10]...
}
```

### Manual Flush

Trigger an immediate flush on demand without waiting for size or timeout.

```go
b := batch.New[int](100, 10*time.Second)
out := b.Run(ctx, in)

b.Flush() // send current batch immediately
```

### Real-Time Batching

A sliding window batcher that only flushes after a period of silence. Useful for event streams where bursts should be processed together.

```go
// flush when 100 items accumulate OR after 100ms of silence
b := batch.NewRealtime[int](100, 100*time.Millisecond)

for r := range b.Run(ctx, events) {
    db.BulkInsert(r.Value)
}
```

## Errors, Termination and Contexts

Every value and its error travel together through the pipeline via `Result[T]`. Errors are never lost or silently dropped.

```go
for r := range out {
    val, err := r.Unwrap()
    if err != nil {
        continue
    }
    fmt.Println(val)
}

// check without unwrapping
if r.IsErr() { ... }

// transform without unwrapping
mapped := result.Map(r, func(n int) string {
    return fmt.Sprintf("id-%d", n)
})

// split a batch of results into values and errors
values, errs := result.Collect(results)
```

Context cancellation is respected everywhere. All goroutines exit cleanly when the context is cancelled.

```go
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()

wp := pool.NewWorkPool(5)
wp.Start(ctx)
```

### Rich Error Types

Errors from pipeline stages and pool tasks carry context about where and how they failed.

```go
var stageErr *result.StageError
if errors.As(r.Err, &stageErr) {
    fmt.Printf("stage %q failed on attempt %d: %v\n",
        stageErr.Stage, stageErr.Attempt, stageErr.Err)
}

var poolErr *result.PoolError
if errors.As(err, &poolErr) {
    fmt.Printf("task %q failed after %d attempts: %v\n",
        poolErr.TaskType, poolErr.Attempts, poolErr.Err)
}
```

### Graceful Termination

Signal shutdown and wait for all in-flight work to drain before exiting.

```go
term := termination.New()

for i := 0; i < 5; i++ {
    if !term.Track() {
        continue // already stopped
    }
    go func() {
        defer term.Done()
        doWork()
    }()
}

term.Stop() // no new work accepted after this
term.Wait() // blocks until all in-flight goroutines finish
```

## Order Preservation

`NewOrderedStage` guarantees that if item X precedes item Y in the input, the result of X precedes the result of Y in the output, regardless of processing time.

```go
stage := pipeline.NewOrderedStage(5, func(ctx context.Context, n int) (string, error) {
    time.Sleep(time.Duration(10-n) * time.Millisecond)
    return fmt.Sprintf("item-%d", n), nil
})

for r := range stage.Run(ctx, in) {
    fmt.Println(r.Value) // always item-1, item-2, item-3...
}
```

## Parallel Streaming and FlatMap

FlatMap expands one item into many, merging all results into a single stream.

```go
users := stream.FlatMap(ctx, departments, 3,
    func(ctx context.Context, dept string) ([]User, error) {
        return api.GetUsersByDepartment(ctx, dept)
    })
```

Use `Map` when order does not matter. Use `OrderedMap` when it does.

```go
out := stream.Map(ctx, in, 5, fetchUser)         // unordered, faster
out := stream.OrderedMap(ctx, in, 5, fetchUser)  // ordered
```

### Fan-out and Fan-in

Distribute work across independent consumers and merge results back.

```go
// split one stream into 3 independent output channels
outputs := stream.FanOut(ctx, in, 3)

// merge multiple streams into one
merged := stream.FanIn(ctx, outputs...)
```

### Split and Merge

Route items to different channels based on a predicate, or combine multiple streams.

```go
// split by predicate
evens, odds := stream.Split(ctx, in, func(n int) bool {
    return n%2 == 0
})

// combine multiple streams
out := stream.Merge(ctx, stream1, stream2, stream3)
```

### Backpressure

Cap in-flight items to prevent a fast producer from overwhelming slow workers.

```go
out := stream.BackpressureMap(ctx, in, 3, func(ctx context.Context, n int) (int, error) {
    return process(n) // at most 3 items in-flight at once
})
```

### Stream Metrics

Observe throughput and failures on any stream operation.

```go
m := stream.NewMetrics()
out := stream.Map(ctx, in, 5, fn, stream.WithMetrics(m))

snap := m.Snapshot()
fmt.Println(snap.Processed, snap.Failed, snap.Active)
```

## Retry with Backoff

Three built-in backoff strategies for resilient operations.

```go
retry.Fixed(1 * time.Second)
retry.Exponential(1*time.Second, 30*time.Second)
retry.ExponentialJitter(1*time.Second, 30*time.Second) // recommended for production
```

Use `Do` for a single operation. Its second argument counts total attempts, including the first call: `3` means at most three calls (one initial attempt and up to two retries).

```go
err := retry.Do(ctx, 3, retry.ExponentialJitter(time.Second, 30*time.Second), func() error {
    return callAPI()
})
```

Use `Stream` to add retry behaviour to any pipeline stage. Its third argument counts total attempts **per item**: `4` means at most four calls for each item.

```go
out := retry.Stream(ctx, in, 4,
    retry.ExponentialJitter(10*time.Millisecond, 1*time.Second),
    func(ctx context.Context, item int) (int, error) {
        return process(item)
    })
```

Both `Do` and `Stream` treat a limit below `1` as `1` (an initial attempt with no retries). In contrast, `pool.WithRetries(n)` counts only additional attempts: `WithRetries(3)` allows up to four calls per task.

### Should-Retry Predicate

Stop retrying immediately on permanent errors without exhausting all attempts.

```go
var ErrPermanent = errors.New("permanent")

out := retry.Stream(ctx, in, 5, retry.ExponentialJitter(time.Second, 30*time.Second),
    func(ctx context.Context, item int) (int, error) {
        return process(item)
    },
    func(err error) bool {
        return !errors.Is(err, ErrPermanent) // only retry non-permanent errors
    },
)
```

### Dead Letter Queue

Route permanently failed items to a separate channel for inspection or reprocessing.

```go
out, dlq := retry.StreamWithDLQ(ctx, in, 3, retry.ExponentialJitter(time.Second, 30*time.Second), fn)

go func() {
    for failed := range dlq {
        log.Printf("item %v failed permanently: %v", failed.Item, failed.Err)
    }
}()

for r := range out {
    fmt.Println(r.Value)
}
```

## Pipeline Builder

Chain more than two stages together with correct error propagation at every step.

```go
stage1 := pipeline.NewStage(3, parseRaw, pipeline.WithName[string, int]("parse"))
stage2 := pipeline.NewStage(3, validate, pipeline.WithName[int, int]("validate"))
stage3 := pipeline.NewStage(3, store,    pipeline.WithName[int, string]("store"))

b := pipeline.Pipe(pipeline.Pipe(pipeline.NewBuilder(stage1), stage2), stage3)

for r := range b.Run(ctx, input) {
    if r.IsErr() {
        fmt.Println(r.Err) // includes stage name from StageError
        continue
    }
    fmt.Println(r.Value)
}
```

### Per-Item Timeout

Set a deadline on individual items without cancelling the whole pipeline.

```go
stage := pipeline.NewStage(5, fetchUser,
    pipeline.WithItemTimeout[int, *User](3*time.Second),
)
```

### Pipeline Metrics

Observe a running stage from a separate goroutine.

```go
m := pipeline.NewMetrics()
stage := pipeline.NewStage(5, fn, pipeline.WithMetrics[int, int](m))

go func() {
    for range time.Tick(time.Second) {
        snap := m.Snapshot()
        fmt.Printf("processed=%d failed=%d active=%d\n",
            snap.Processed, snap.Failed, snap.Active)
    }
}()
```

## Go 1.23 Iterators

Convert any channel into a composable iterator.

```go
seq := iter.FromChan(ctx, numbersChan)

results := iter.Collect(
    iter.Map(
        iter.Filter(seq, func(n int) bool { return n%2 == 0 }),
        func(n int) int { return n * 2 },
    ),
)
```

To convert the composed iterator back into a channel and receive callback
panics as errors, use `iter.ToResultChan`:

```go
for r := range iter.ToResultChan(ctx, iter.Map(seq, func(n int) int { return n * 2 })) {
    if r.Err != nil {
        log.Println(r.Err)
        break
    }
    fmt.Println(r.Value)
}
```

Unlike `iter.ToChan`, the result-returning variant reports a recovered panic as
a terminal `*result.PanicError`; values already yielded are preserved.

## Performance

FlowChan is built for work that waits: HTTP calls, database writes, queue and file I/O. In that regime its coordination cost disappears next to the work itself. With trivial CPU-bound work you are measuring pure coordination, which is the worst case for any concurrency library, and the tables below show that case too.

### Method

- Every benchmark pushes `b.N` items through one run of the component, so `ns/op` is the cost **per item**, not per run.
- **Baseline** rows are hand-written equivalents that use only goroutines, channels and a `sync.WaitGroup`, with the same worker count and buffer sizes. They have no panic recovery, no cancellation and no metrics. "vs baseline" is FlowChan's cost relative to that.
- Rows named `workers=N` fix the worker count; every other row uses `GOMAXPROCS` workers.
- Numbers are the median of repeated runs on the machine named below.

### Results

_go1.26 on linux/amd64, 12th Gen Intel(R) Core(TM) i5-12450H, GOMAXPROCS=12, median of 6 runs._

#### Per-item overhead (no-op work)

| Benchmark | ns/op | B/op | allocs/op | vs baseline |
|---|---:|---:|---:|---:|
| Baseline | 201 | 0 | 0 | 1.00x |
| StreamMap | 297 | 0 | 0 | 1.48x |
| OrderedMap | 869 | 0 | 0 | 4.32x |
| BackpressureMap | 914 | 88 | 2 | 4.55x |
| PipelineStage | 273 | 0 | 0 | 1.36x |
| PipelineChain2Stages | 1,053 | 0 | 0 | 5.24x |

#### Worker pool throughput (no-op tasks)

| Benchmark | ns/op | B/op | allocs/op | vs baseline |
|---|---:|---:|---:|---:|
| Baseline | 117 | 0 | 0 | 1.00x |
| WorkPool | 496 | 0 | 0 | 4.22x |

#### Latency-bound work (1 ms per item)

| Benchmark | ns/op | items/s | B/op | allocs/op |
|---|---:|---:|---:|---:|
| Baseline/workers=1 | 1,091,926 | 916 | 2 | 0 |
| Baseline/workers=4 | 279,691 | 3,576 | 0 | 0 |
| Baseline/workers=16 | 70,316 | 14,222 | 0 | 0 |
| Baseline/workers=64 | 17,990 | 55,588 | 0 | 0 |
| StreamMap/workers=1 | 1,093,310 | 915 | 2 | 0 |
| StreamMap/workers=4 | 280,190 | 3,569 | 0 | 0 |
| StreamMap/workers=16 | 70,698 | 14,144 | 0 | 0 |
| StreamMap/workers=64 | 18,072 | 55,334 | 0 | 0 |
| WorkPool/workers=1 | 1,090,185 | 917 | 0 | 0 |
| WorkPool/workers=4 | 280,180 | 3,569 | 0 | 0 |
| WorkPool/workers=16 | 70,810 | 14,122 | 0 | 0 |
| WorkPool/workers=64 | 18,190 | 54,978 | 0 | 0 |

#### Cost of ordering (uneven work, 16 workers)

| Benchmark | ns/op | items/s | B/op | allocs/op |
|---|---:|---:|---:|---:|
| StreamMap | 90,768 | 11,017 | 0 | 0 |
| OrderedMap | 90,628 | 11,034 | 0 | 0 |

#### Cost of panic recovery

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| Baseline | 1.58 | 0 | 0 |
| ResultCatch | 3.84 | 0 | 0 |

#### Cost of retry when the first attempt succeeds

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| Baseline | 0.15 | 0 | 0 |
| Do | 7.70 | 0 | 0 |
| Wrap | 8.04 | 0 | 0 |

#### Batching (batches of 100)

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| Baseline | 49.2 | 8 | 0 |
| Batcher | 143 | 11 | 0 |
| RealtimeBatcher | 425 | 256 | 3 |

### What the numbers say

- **Real work (Latency table).** With 1 ms of work per item, `stream.Map` and `WorkPool` stay within about 1% of the hand-written baseline at every worker count (55,334 vs 55,588 items/s at 64 workers). Throughput scales almost linearly with workers: 915 items/s at 1 worker, 55,334 at 64, about 60 times more.
- **No-op work (Overhead and Pool tables).** This is the worst case, because the work is free and you see only coordination. `stream.Map` and `pipeline.Stage` cost about 70 to 100 ns more per item than a bare goroutine loop. `WorkPool` costs about 380 ns more per task (roughly 2 million tasks per second), because every task is tracked so that `Drain` and `Stop` can guarantee nothing is silently dropped. `OrderedMap`, `BackpressureMap` and chained stages cost more per item because they do more: a bounded reorder window, a goroutine per item, and extra goroutines and channel hops per stage. As soon as items do real work, none of this is visible (see the Latency table).
- **Ordering.** With uneven work, `OrderedMap` runs at the same throughput as `Map` (11,034 vs 11,017 items/s), because workers may run a bounded distance ahead of the oldest unfinished item.
- **Safety is cheap.** Every user callback runs under panic recovery, which adds about 2 ns per call with no allocations. A retry wrapper whose first attempt succeeds adds under 10 ns and no allocations.

### Reproducing

```bash
./scripts/bench.sh                                # full run, prints the tables above
COUNT=1 BENCHTIME=200ms ./scripts/bench.sh        # quick smoke run
go test ./benchmarks -run '^$' -bench . -benchmem # everything, including the older per-run benchmarks
```

Absolute numbers depend on your hardware, Go version and how busy the machine is. The ratios and the scaling shape are what carry over.

## Testing Strategy

All packages are tested with the `-race` flag and goroutine leak detection via `goleak`.

```bash
go test ./... -race -timeout 60s
./scripts/bench.sh
```

Tests cover correctness, cancellation, error propagation, ordering, backpressure, and concurrency limits.

## Project Structure

```
flowchan/
├── go.mod
├── pool/               # Task interface, reusable WorkPool, retries, metrics
├── result/             # Result[T], StageError, PoolError, RetryableError
├── pipeline/
│   ├── stage.go        # Stage[In,Out], Chain, WithName, WithItemTimeout
│   ├── ordered.go      # OrderedStage - strict output ordering
│   ├── builder.go      # Pipe - chain more than two stages
│   └── metrics.go      # live throughput and failure counters
├── batch/
│   ├── batch.go        # fixed size + timeout batching, manual flush
│   └── realtime.go     # sliding window realtime batching
├── stream/
│   ├── stream.go       # Map, OrderedMap, FlatMap, WithMetrics
│   ├── fanout.go       # FanOut, FanIn
│   ├── split.go        # Split, Merge
│   └── backpressure.go # BackpressureMap
├── retry/
│   ├── retry.go        # Fixed, Exponential, ExponentialJitter, Do, Stream
│   └── dlq.go          # StreamWithDLQ - dead letter queue
├── termination/        # graceful shutdown, drain in-flight work
├── iter/               # Seq iterators, Filter, Map, Collect
├── internal/
│   └── xatomic/        # shared atomic wrappers
└── example/            # end-to-end usage of all packages
```

Packages only depend downward. Nothing in `pool` imports `pipeline`. `result` imports nothing from FlowChan. Any package can be used independently.

## Acknowledgements

Thanks to [Rill](https://github.com/destel/rill) for being an inspiring read and a source of ideas for some of the concurrency patterns used in this project.

## License

MIT
