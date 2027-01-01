package batch

import (
	"context"
	"reflect"
	"testing"
	"time"
)

func TestBatch_ManualFlush(t *testing.T) {
	b := New[int](100, 10*time.Second)

	in := make(chan int)
	out := b.Run(context.Background(), in)

	go func() {
		in <- 1
		in <- 2
		in <- 3
		time.Sleep(20 * time.Millisecond)
		b.Flush()
		close(in) // close so batcher goroutine exits cleanly
	}()

	select {
	case r := <-out:
		if r.IsErr() {
			t.Fatal("unexpected error")
		}
		if len(r.Value) != 3 {
			t.Errorf("expected 3 items, got %d", len(r.Value))
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for manual flush")
	}

	// drain out so the batcher goroutine can exit
	for range out {
	}
}

// A request made before Run must not interrupt a fresh batch, no matter
// which ready channel the batching goroutine selects first.
func TestBatch_FlushBeforeRunDoesNotSplitFirstBatch(t *testing.T) {
	for i := 0; i < 200; i++ {
		b := New[int](10, time.Hour)
		b.Flush()
		in := make(chan int, 3)
		in <- 1
		in <- 2
		in <- 3
		close(in)
		var batches [][]int
		for r := range b.Run(context.Background(), in) {
			if r.IsErr() {
				t.Fatal(r.Err)
			}
			batches = append(batches, r.Value)
		}
		if len(batches) != 1 || !reflect.DeepEqual(batches[0], []int{1, 2, 3}) {
			t.Fatalf("run %d: got %v, want [[1 2 3]]", i, batches)
		}
	}
}
