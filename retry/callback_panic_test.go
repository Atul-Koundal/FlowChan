package retry

import (
	"context"
	"errors"
	"testing"
	"time"

	fresult "github.com/Atul-Koundal/FlowChan/result"
)

func panickingBackoff(int) time.Duration { panic("bad callback") }

func panickingPredicate(error) bool { panic("bad callback") }

func assertCallbackPanic(t *testing.T, err, last error) {
	t.Helper()
	var pe *fresult.PanicError
	if !errors.As(err, &pe) || pe.Value != "bad callback" {
		t.Fatalf("expected *PanicError, got %v", err)
	}
	if !errors.Is(err, last) {
		t.Fatalf("the last failure was lost: %v", err)
	}
}

func TestDo_CallbackPanicIsReported(t *testing.T) {
	want := errors.New("x")
	for name, tc := range map[string]struct {
		strategy    BackoffStrategy
		shouldRetry ShouldRetryFunc
	}{
		"strategy":    {strategy: panickingBackoff},
		"shouldRetry": {shouldRetry: panickingPredicate},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			err := Do(context.Background(), 3, tc.strategy, func() error {
				calls++
				return want
			}, tc.shouldRetry)
			assertCallbackPanic(t, err, want)
			if calls != 1 {
				t.Fatalf("expected 1 call, got %d", calls)
			}
		})
	}
}

func TestStream_CallbackPanicDoesNotStopTheStream(t *testing.T) {
	want := errors.New("x")
	in := make(chan int, 2)
	in <- 1
	in <- 2
	close(in)

	out := Stream(context.Background(), in, 2, nil,
		func(_ context.Context, item int) (int, error) {
			if item == 1 {
				return 0, want
			}
			return item, nil
		}, panickingPredicate)

	assertCallbackPanic(t, (<-out).Err, want)
	if r := <-out; r.Err != nil || r.Value != 2 {
		t.Fatalf("second item: %+v", r)
	}
	if _, ok := <-out; ok {
		t.Fatal("expected the output channel to be closed")
	}
}

func TestStreamWithDLQ_CallbackPanicRoutesToDLQ(t *testing.T) {
	in := make(chan int, 1)
	in <- 7
	close(in)

	out, dlq := StreamWithDLQ(context.Background(), in, 2, panickingBackoff,
		func(context.Context, int) (int, error) { return 0, errors.New("x") })

	if failed, ok := <-dlq; !ok || failed.Item != 7 {
		t.Fatalf("expected item 7 in the DLQ, got %+v (open: %v)", failed, ok)
	}
	for r := range out {
		t.Fatalf("unexpected output: %+v", r)
	}
}

func TestDo_CancellationDuringPanic(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	err := Do(ctx, 3, nil, func() error {
		calls++
		cancel()
		panic("bad callback")
	})
	var pe *fresult.PanicError
	if calls != 1 || !errors.As(err, &pe) || pe.Value != "bad callback" || !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v after %d calls; want cancellation and PanicError after one call", err, calls)
	}
}
