// Package pipeline provides composable, concurrent processing stages.
// A Stage transforms a stream of inputs into a stream of Results,
// and Chain connects stages so the output of one feeds the next.
package pipeline

import (
	"context"
	"errors"
	"sync"
	"time"

	fresult "github.com/Atul-Koundal/FlowChan/result"
)

// Stage represents a single concurrent transformation step.
// It reads from an input channel, applies fn using the configured
// number of workers, and writes results to an output channel.
type Stage[In, Out any] struct {
	name        string
	workers     int
	fn          func(context.Context, In) (Out, error)
	rateLimit   int
	itemTimeout time.Duration
	metrics     *Metrics
}

// StageOption configures optional behaviour on a Stage.
type StageOption[In, Out any] func(*Stage[In, Out])

// WithName sets the stage name used in error messages. Recommended
// when chaining multiple stages so errors identify their source.
func WithName[In, Out any](name string) StageOption[In, Out] {
	return func(s *Stage[In, Out]) {
		s.name = name
	}
}

// WithRateLimit caps the stage to itemsPerSecond across all workers
// combined. Use this to avoid overwhelming downstream APIs or databases.
// Values of itemsPerSecond that are zero or negative disable rate
// limiting, so the stage never panics on an invalid cap.
func WithRateLimit[In, Out any](itemsPerSecond int) StageOption[In, Out] {
	return func(s *Stage[In, Out]) {
		if itemsPerSecond <= 0 {
			s.rateLimit = 0
			return
		}
		s.rateLimit = itemsPerSecond
	}
}

// WithMetrics attaches a Metrics collector to the stage. Call Snapshot()
// at any time to inspect throughput, failures, and active workers.
func WithMetrics[In, Out any](m *Metrics) StageOption[In, Out] {
	return func(s *Stage[In, Out]) {
		s.metrics = m
	}
}

// WithItemTimeout sets a maximum duration for processing a single item.
// If fn takes longer than the timeout, that item fails with a timeout
// error and the next item is processed normally.
func WithItemTimeout[In, Out any](d time.Duration) StageOption[In, Out] {
	return func(s *Stage[In, Out]) {
		s.itemTimeout = d
	}
}

// NewStage creates a stage that runs fn across the given number of
// concurrent workers.
func NewStage[In, Out any](workers int, fn func(context.Context, In) (Out, error), opts ...StageOption[In, Out]) *Stage[In, Out] {
	if workers < 1 {
		workers = 1
	}
	s := &Stage[In, Out]{workers: workers, fn: fn}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Run starts the stage. It returns immediately with an output channel
// that closes once all input has been processed or the context is done.
// Panics inside fn are recovered and converted into Result errors.
func (s *Stage[In, Out]) Run(ctx context.Context, in <-chan In) <-chan fresult.Result[Out] {
	out := make(chan fresult.Result[Out], s.workers)

	var limiter *time.Ticker
	var limiterC <-chan time.Time
	if s.rateLimit > 0 {
		interval := time.Second / time.Duration(s.rateLimit)
		if interval <= 0 {
			interval = time.Nanosecond
		}
		limiter = time.NewTicker(interval)
		limiterC = limiter.C
	}

	var wg sync.WaitGroup
	for i := 0; i < s.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.runWorker(ctx, in, out, limiterC)
		}()
	}

	go func() {
		wg.Wait()
		if limiter != nil {
			limiter.Stop()
		}
		close(out)
	}()

	return out
}

// runWorker is the per-goroutine loop. Separated from Run so that
// recover() cleanly catches a panic from a single item without
// taking down the whole stage.
func (s *Stage[In, Out]) runWorker(ctx context.Context, in <-chan In, out chan<- fresult.Result[Out], limiterC <-chan time.Time) {
	for {
		select {
		case val, ok := <-in:
			if !ok {
				return
			}

			if limiterC != nil {
				select {
				case <-limiterC:
				case <-ctx.Done():
					return
				}
			}

			// A ready input or rate-limit tick can win the select after cancellation.
			if ctx.Err() != nil {
				return
			}

			if s.metrics != nil {
				s.metrics.active.Add(1)
			}

			result, err := s.process(ctx, val)

			if s.metrics != nil {
				s.metrics.active.Add(-1)
				s.metrics.processed.Add(1)
				if err != nil {
					s.metrics.failed.Add(1)
				}
			}

			select {
			case out <- fresult.Result[Out]{Value: result, Err: err}:
			case <-ctx.Done():
				return
			}

		case <-ctx.Done():
			return
		}
	}
}

// process calls fn with an optional per-item timeout and recovers
// any panic, converting it into a *result.PanicError so a single bad
// item cannot crash the whole stage. The item timeout only takes effect
// if fn honours its context. Errors, including recovered panics, are
// wrapped in a StageError when the stage has a name. Its Attempt is the
// count reported by the error itself, as *retry.RetryError does, or 1.
func (s *Stage[In, Out]) process(ctx context.Context, val In) (Out, error) {
	if s.itemTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.itemTimeout)
		defer cancel()
	}

	out, err := fresult.Catch(func() (Out, error) { return s.fn(ctx, val) })
	if err != nil && s.name != "" {
		err = &fresult.StageError{Stage: s.name, Attempt: attemptCount(err), Err: err}
	}
	return out, err
}

// attemptCount returns the number of attempts err says were made, or 1
// if it does not say.
func attemptCount(err error) int {
	var counted interface{ AttemptCount() int }
	if errors.As(err, &counted) {
		return counted.AttemptCount()
	}
	return 1
}

// Pipeline chains multiple stages so the output of one feeds the next.
type Pipeline[In, Out any] struct {
	run func(context.Context, <-chan In) <-chan fresult.Result[Out]
}

// Chain connects two stages into a single pipeline. Errors produced
// by the first stage are NOT dropped - they are forwarded directly
// to the final output, alongside results from the second stage.
// Only successful values from the first stage are passed into the second.
func Chain[In, Mid, Out any](
	first *Stage[In, Mid],
	second *Stage[Mid, Out],
) *Pipeline[In, Out] {
	return &Pipeline[In, Out]{
		run: func(ctx context.Context, in <-chan In) <-chan fresult.Result[Out] {
			midResults := first.Run(ctx, in)

			midValues := make(chan Mid, first.workers)
			errOut := make(chan fresult.Result[Out], first.workers)

			go func() {
				defer close(midValues)
				defer close(errOut)
				for r := range midResults {
					if r.Err != nil {
						select {
						case errOut <- fresult.Result[Out]{Err: r.Err}:
						case <-ctx.Done():
							return
						}
						continue
					}
					select {
					case midValues <- r.Value:
					case <-ctx.Done():
						return
					}
				}
			}()

			secondOut := second.Run(ctx, midValues)

			finalOut := make(chan fresult.Result[Out], second.workers)
			var wg sync.WaitGroup
			wg.Add(2)

			go func() {
				defer wg.Done()
				for r := range errOut {
					select {
					case finalOut <- r:
					case <-ctx.Done():
						return
					}
				}
			}()

			go func() {
				defer wg.Done()
				for r := range secondOut {
					select {
					case finalOut <- r:
					case <-ctx.Done():
						return
					}
				}
			}()

			go func() {
				wg.Wait()
				close(finalOut)
			}()

			return finalOut
		},
	}
}

// Run executes the pipeline against in and returns the combined
// output stream from all stages.
func (p *Pipeline[In, Out]) Run(ctx context.Context, in <-chan In) <-chan fresult.Result[Out] {
	return p.run(ctx, in)
}
