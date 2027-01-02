# Changelog

All notable changes to FlowChan will be documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).
FlowChan uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Security policy, issue and pull request templates, and weekly dependabot updates
- `iter.ToResultChan` reports iterator and callback panics as a terminal `*result.PanicError` while preserving values already yielded

### Changed

**`batch/`**
- `RealtimeBatcher` reuses its sliding window timer to reduce allocations (#60, #59)

### Fixed

**`batch/`**
- A `Batcher.Flush` call before `Run` no longer splits the first batch
- `Batcher` timeout now starts when the first item of a batch arrives instead of at `Run`, so items are no longer flushed early in tiny batches and an idle batcher no longer wakes up on a ticker

**`pipeline/`**
- `WithRateLimit` above 1,000,000,000 items per second no longer panics when the stage runs
- `WithRateLimit` treats a zero or negative cap as unlimited and documents that fallback
- `StageError.Attempt` reports the real number of attempts when a named stage uses `retry.Wrap`, instead of always 1
- `Stage` and `OrderedStage` no longer start callbacks for queued items when their context is already canceled

**`pool/`**
- A panic in the `WithRetryBackoff` strategy is reported as a `*result.PanicError` instead of crashing the process
- `WithRateLimit` treats a zero or negative cap as unlimited and documents that fallback
- `WithRetries` treats a negative count as 0 instead of skipping every task and reporting a nil error
- `Submit` returns `false` instead of blocking forever when `Stop` is called while it waits on the rate limiter

**`retry/`**
- A panic in a `BackoffStrategy` or `ShouldRetryFunc` is reported as a `*result.PanicError` instead of crashing the process
- `StreamWithDLQ` no longer sends an item interrupted by context cancellation to the DLQ at random; it is reported on neither channel
- Cancellation during a failed retry preserves the last failure; cancellation on the final retryable attempt also preserves `RetryError` and the attempt count reported by named pipeline stages

**`stream/`**
- `Map`, `FlatMap`, `BackpressureMap`, and `OrderedMap` no longer start callbacks for queued items when their context is already canceled

**`termination/`**
- `WaitContext` now returns `nil` when shutdown has already completed, even if the context is canceled or its deadline has expired

**`stream/`**
- `FanOut` output channels are unbuffered, so a stalled consumer holds back the one item it is blocked on, as its documentation promises, instead of two

## [0.2.0] - 2026-10-13

### Added

**`pool/`**
- Reusable WorkPool with Start, Submit, Drain, Stop API
- WithRateLimit option to cap tasks per second
- WithMetrics option for live throughput and failure counters
- Panic recovery in safeProcess converts panics to errors
- Rich PoolError type carries task type name and attempt count

**`result/`**
- Renamed from errors/ to avoid shadowing Go standard library
- StageError carries stage name and attempt number
- PoolError carries task type and attempt count
- RetryableError distinguishes transient from permanent failures
- IsRetryable helper for should-retry predicates

**`pipeline/`**
- WithName option sets stage name used in StageError messages
- WithItemTimeout option sets per-item processing deadline
- WithRateLimit option caps throughput across all workers
- WithMetrics option exposes live counters
- Builder and Pipe for chaining more than two stages
- Panic recovery in process converts panics to errors

**`batch/`**
- Flush method triggers immediate flush without waiting for size or timeout

**`stream/`**
- FanOut distributes one stream across N output channels
- FanIn merges N input channels into one output channel
- Split divides a stream into two channels by predicate
- Merge combines multiple streams into one
- WithMetrics option on Map for live counters

**`retry/`**
- ShouldRetryFunc predicate stops retrying on permanent errors
- AlwaysRetry and NeverRetry built-in predicates
- StreamWithDLQ routes permanently failed items to a dead letter queue
- FailedItem carries the original item and last error

**`internal/xatomic/`**
- Shared atomic wrapper types used by pool, pipeline, and stream metrics
- Eliminates duplicated atomic code across packages

### Changed
- errors/ package renamed to result/ to avoid shadowing Go standard library
- pool.NewWorkPool no longer accepts a task slice - use Submit instead
- pool.WorkPool.Run removed - replaced by Start/Submit/Drain/Stop
