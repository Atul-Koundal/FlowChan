package batch

import (
	"context"
	"testing"
	"time"
)

func TestRealtime_FlushesOnSilence(t *testing.T) {
	b := NewRealtime[int](100, 100*time.Millisecond)

	in := make(chan int, 3)
	in <- 1
	in <- 2
	in <- 3
	close(in)

	out := b.Run(context.Background(), in)

	select {
	case r := <-out:
		if r.IsErr() {
			t.Fatal("unexpected error")
		}
		if len(r.Value) != 3 {
			t.Errorf("expected 3 items, got %d", len(r.Value))
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out - sliding window did not flush")
	}
}

func TestRealtime_WindowResetsByNewItems(t *testing.T) {
	b := NewRealtime[int](100, 150*time.Millisecond)

	in := make(chan int)
	go func() {
		defer close(in)
		// send items every 100ms - window keeps resetting
		// so no flush should happen until we stop
		for i := 0; i < 3; i++ {
			in <- i
			time.Sleep(100 * time.Millisecond)
		}
		// now go silent - flush should happen after 150ms
	}()

	out := b.Run(context.Background(), in)

	var batches [][]int
	for r := range out {
		batches = append(batches, r.Value)
	}

	// all 3 items should arrive in one batch since channel closed
	if len(batches) != 1 {
		t.Errorf("expected 1 batch, got %d", len(batches))
	}
}

func TestRealtime_FlushesOnSizeLimit(t *testing.T) {
	b := NewRealtime[int](3, 1*time.Second)

	in := make(chan int, 6)
	for i := 1; i <= 6; i++ {
		in <- i
	}
	close(in)

	out := b.Run(context.Background(), in)

	var batches [][]int
	for r := range out {
		batches = append(batches, r.Value)
	}

	if len(batches) != 2 {
		t.Fatalf("expected 2 batches, got %d", len(batches))
	}
}

// A new item must always push the sliding window out; a timer from an
// earlier item must never cause a premature flush.
func TestRealtime_NoStaleTimerFlush(t *testing.T) {
	const (
		window = 30 * time.Millisecond
		items  = 50
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	in := make(chan int)
	out := NewRealtime[int](1000, window).Run(ctx, in)

	go func() {
		defer close(in)
		for i := 0; i < items; i++ {
			in <- i
			// gap just under the window: the batch must keep growing
			time.Sleep(window - 10*time.Millisecond)
		}
	}()

	total, batches := 0, 0
	for r := range out {
		total += len(r.Value)
		batches++
	}
	if total != items {
		t.Fatalf("lost items: got %d want %d", total, items)
	}
	// every gap is below the window, so everything should arrive as one
	// batch (flushed when in closes)
	if batches != 1 {
		t.Fatalf("expected 1 batch, got %d (stale timer fired?)", batches)
	}
}
