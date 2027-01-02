package batch

import (
	"context"
	"slices"
	"testing"
	"time"
)

func TestRealtime_BlockedSizeFlushDoesNotShortenNextWindow(t *testing.T) {
	const window = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	in := make(chan int)
	out := NewRealtime[int](2, window).Run(ctx, in)

	send := func(item int) {
		t.Helper()
		select {
		case in <- item:
		case <-ctx.Done():
			t.Fatalf("timed out sending item %d", item)
		}
	}
	expect := func(want ...int) {
		t.Helper()
		select {
		case r, ok := <-out:
			if !ok || r.IsErr() || !slices.Equal(r.Value, want) {
				t.Fatalf("got %v (open=%t), want batch %v", r, ok, want)
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for batch %v", want)
		}
	}

	// The first batch fills out. The unbuffered fourth send places the
	// second batch in the worker, with no output slot until we receive.
	for i := 1; i <= 4; i++ {
		send(i)
	}
	time.Sleep(2 * window)
	expect(1, 2)
	expect(3, 4)

	start := time.Now()
	send(5)
	expect(5)
	if elapsed := time.Since(start); elapsed < window {
		t.Fatalf("next batch flushed after %v, want at least %v", elapsed, window)
	}
	close(in)
	select {
	case r, ok := <-out:
		if ok {
			t.Fatalf("unexpected extra batch %v", r)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for output to close")
	}
}
