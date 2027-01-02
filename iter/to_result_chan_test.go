package iter

import (
	"context"
	"errors"
	"testing"
	"time"

	fresult "github.com/Atul-Koundal/FlowChan/result"

	"go.uber.org/goleak"
)

func TestToResultChanValues(t *testing.T) {
	ctx := context.Background()
	input := make(chan int, 3)
	input <- 1
	input <- 2
	input <- 3
	close(input)

	seq := Map(Filter(FromChan(ctx, input), func(n int) bool { return n != 2 }), func(n int) int { return n * 10 })
	out := ToResultChan(ctx, seq)
	for _, want := range []int{10, 30} {
		got, ok := <-out
		if !ok || got.Value != want || got.Err != nil {
			t.Fatalf("expected successful value %d, got %+v (open=%v)", want, got, ok)
		}
	}
	if _, ok := <-out; ok {
		t.Fatal("expected closed result channel")
	}
}

func TestToResultChanEmpty(t *testing.T) {
	ctx := context.Background()
	input := make(chan int)
	close(input)
	if _, ok := <-ToResultChan(ctx, FromChan(ctx, input)); ok {
		t.Fatal("expected empty output")
	}
}

func TestToResultChanPanic(t *testing.T) {
	sentinel := errors.New("callback failed")
	for _, tc := range []struct {
		name string
		wrap func(Seq[int]) Seq[int]
	}{
		{"map", func(seq Seq[int]) Seq[int] {
			return Map(seq, func(n int) int {
				if n == 2 {
					panic(sentinel)
				}
				return n
			})
		}},
		{"filter", func(seq Seq[int]) Seq[int] {
			return Filter(seq, func(n int) bool {
				if n == 2 {
					panic(sentinel)
				}
				return true
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			input := make(chan int, 3)
			input <- 1
			input <- 2
			input <- 3
			close(input)

			out := ToResultChan(ctx, tc.wrap(FromChan(ctx, input)))
			first, ok := <-out
			if !ok || first.Value != 1 || first.Err != nil {
				t.Fatalf("expected first value, got %+v (open=%v)", first, ok)
			}
			last, ok := <-out
			var panicErr *fresult.PanicError
			if !ok || !errors.As(last.Err, &panicErr) || !errors.Is(last.Err, sentinel) || len(panicErr.Stack) == 0 {
				t.Fatalf("expected wrapped panic error with stack, got %+v (open=%v)", last, ok)
			}
			if _, ok := <-out; ok {
				t.Fatal("expected the sequence to stop after the error")
			}
		})
	}
}

func TestToResultChanCancellationWhileSending(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started := make(chan struct{})
	finished := make(chan struct{})
	out := ToResultChan(ctx, Seq[int](func(yield func(int) bool) {
		defer close(finished)
		close(started)
		if yield(1) {
			t.Error("yield did not stop on cancellation")
		}
	}))
	<-started
	cancel()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("sequence did not stop while the output was unread")
	}
	if _, ok := <-out; ok {
		t.Fatal("expected closed output after cancellation")
	}
}

func TestToResultChanAlreadyCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	called := false
	out := ToResultChan(ctx, Seq[int](func(func(int) bool) {
		called = true
	}))
	select {
	case _, ok := <-out:
		if ok {
			t.Fatal("expected closed output for already-cancelled context")
		}
	case <-time.After(time.Second):
		t.Fatal("output did not close for already-cancelled context")
	}
	if called {
		t.Fatal("sequence was invoked despite already-cancelled context")
	}
}

func TestToResultChanCancelledPanic(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out := ToResultChan(ctx, Seq[int](func(func(int) bool) {
		cancel()
		panic("cancelled callback")
	}))
	if _, ok := <-out; ok {
		t.Fatal("expected closed output when context was already cancelled")
	}
}

func TestToResultChanCancellationWithUnreadError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started := make(chan struct{})
	out := ToResultChan(ctx, Seq[int](func(func(int) bool) {
		close(started)
		panic("unread callback error")
	}))
	<-started
	cancel()
	// Do not receive from out until the worker has stopped. Otherwise a
	// successful receive might hide a send that ignores cancellation.
	goleak.VerifyNone(t)
	if _, ok := <-out; ok {
		t.Fatal("expected closed output after cancellation")
	}
}
