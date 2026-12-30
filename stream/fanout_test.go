package stream

import (
	"context"
	"sync"
	"testing"
	"time"

	fresult "github.com/Atul-Koundal/FlowChan/result"
)

func toResultChan[T any](items ...T) <-chan fresult.Result[T] {
	ch := make(chan fresult.Result[T], len(items))
	for _, item := range items {
		ch <- fresult.Result[T]{Value: item}
	}
	close(ch)
	return ch
}

func TestFanOut_DistributesItems(t *testing.T) {
	in := toResultChan(1, 2, 3, 4, 5, 6)
	outputs := FanOut(context.Background(), in, 3)

	var mu sync.Mutex
	var all []int
	var wg sync.WaitGroup

	for _, out := range outputs {
		wg.Add(1)
		go func(ch <-chan fresult.Result[int]) {
			defer wg.Done()
			for r := range ch {
				mu.Lock()
				all = append(all, r.Value)
				mu.Unlock()
			}
		}(out)
	}

	wg.Wait()

	if len(all) != 6 {
		t.Errorf("expected 6 items total, got %d", len(all))
	}
}

func TestFanOut_Cancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	in := toResultChan(1, 2, 3)
	outputs := FanOut(ctx, in, 2)

	for _, out := range outputs {
		for range out {
		}
	}
}

func TestFanIn_MergesChannels(t *testing.T) {
	ch1 := toResultChan(1, 2, 3)
	ch2 := toResultChan(4, 5, 6)

	out := FanIn(context.Background(), ch1, ch2)

	var results []int
	for r := range out {
		results = append(results, r.Value)
	}

	if len(results) != 6 {
		t.Errorf("expected 6 items, got %d", len(results))
	}
}

func TestFanIn_Cancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	ch1 := toResultChan(1, 2, 3)
	ch2 := toResultChan(4, 5, 6)

	out := FanIn(ctx, ch1, ch2)
	for range out {
	}
}

// A consumer that stops reading must not hold more than the one item its
// goroutine is blocked on: the other outputs have to keep flowing.
func TestFanOut_StalledConsumerHoldsOneItem(t *testing.T) {
	in := make(chan fresult.Result[int])
	outputs := FanOut(context.Background(), in, 2)

	// outs[1] keeps reading, so everything outs[0] cannot take lands here.
	go func() {
		for range outputs[1] {
		}
	}()

	sent := make(chan struct{})
	go func() {
		defer close(sent)
		defer close(in)
		for i := 0; i < 100; i++ {
			select {
			case in <- fresult.Result[int]{Value: i}:
			case <-time.After(5 * time.Second):
				return
			}
		}
	}()

	// outs[0] is not read until the writer is done, so anything it holds is
	// held by the fan-out itself.
	<-sent

	held := 0
	for range outputs[0] {
		held++
	}
	if held > 1 {
		t.Fatalf("a stalled consumer held %d items, want at most 1", held)
	}
}
