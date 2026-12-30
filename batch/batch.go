// Package batch groups items from a channel into slices, flushing on
// size, on a timer, or on demand. Batchers never block on a consumer
// that has stopped reading once the context is cancelled.
package batch

import (
	"context"
	"time"

	fresult "github.com/Atul-Koundal/FlowChan/result"
)

// Batcher groups items from an input channel into batches, flushing
// when either the batch reaches size items or timeout elapses after
// the first item of the batch arrived, whichever comes first. Call
// Flush() to trigger an immediate flush.
type Batcher[T any] struct {
	size    int
	timeout time.Duration
	flushCh chan struct{}
}

// New creates a Batcher that flushes when size items accumulate or
// timeout elapses after the first item of a batch arrived. Both
// triggers are active simultaneously. The timeout is not running while
// the batch is empty.
func New[T any](size int, timeout time.Duration) *Batcher[T] {
	if size < 1 {
		size = 1
	}
	if timeout <= 0 {
		timeout = time.Second
	}
	return &Batcher[T]{
		size:    size,
		timeout: timeout,
		flushCh: make(chan struct{}, 1),
	}
}

// Flush triggers an immediate flush of the current batch regardless
// of size or timeout. Non-blocking - if a flush is already pending
// it has no additional effect. A call before Run starts does not
// affect the next run.
func (b *Batcher[T]) Flush() {
	select {
	case b.flushCh <- struct{}{}:
	default: // flush already pending, skip
	}
}

// Run starts batching items from in. The returned channel closes when
// in closes or the context is cancelled. When in closes, a final partial
// batch is flushed before the channel closes. When ctx is cancelled the
// final batch is delivered only if the consumer can take it immediately;
// the goroutine never blocks on an abandoned consumer.
func (b *Batcher[T]) Run(ctx context.Context, in <-chan T) <-chan fresult.Result[[]T] {
	// Discard a request made before this run: there was no batch to flush.
	// Do this synchronously so a request made after Run returns is not lost.
	select {
	case <-b.flushCh:
	default:
	}
	out := make(chan fresult.Result[[]T], 1)

	go func() {
		defer close(out)

		batch := make([]T, 0, b.size)

		// The timeout timer only runs while the batch is non-empty. It starts
		// when the first item arrives and is stopped by every flush, so the
		// timeout is measured from the first item, not from Run.
		var timer *time.Timer
		var timerCh <-chan time.Time
		defer func() {
			if timer != nil {
				timer.Stop()
			}
		}()

		// flush sends the pending batch. It reports false if ctx was
		// cancelled while waiting for the consumer, in which case the
		// batch is abandoned and the goroutine must exit.
		flush := func() bool {
			if len(batch) == 0 {
				return true
			}
			toSend := make([]T, len(batch))
			copy(toSend, batch)
			select {
			case out <- fresult.Result[[]T]{Value: toSend}:
				batch = batch[:0]
				if timer != nil {
					timer.Stop()
					timer = nil
					timerCh = nil
				}
				return true
			case <-ctx.Done():
				return false
			}
		}

		for {
			select {
			case item, ok := <-in:
				if !ok {
					flush()
					return
				}
				batch = append(batch, item)
				if len(batch) >= b.size {
					if !flush() {
						return
					}
				} else if timer == nil {
					// first item of a new batch: start the timeout
					timer = time.NewTimer(b.timeout)
					timerCh = timer.C
				}

			case <-timerCh:
				if !flush() {
					return
				}

			case <-b.flushCh:
				// manual flush triggered by caller
				if !flush() {
					return
				}

			case <-ctx.Done():
				// best effort: hand over what we have if the consumer
				// is still reading, but never block after cancellation
				if len(batch) > 0 {
					select {
					case out <- fresult.Result[[]T]{Value: append([]T(nil), batch...)}:
					default:
					}
				}
				return
			}
		}
	}()

	return out
}
