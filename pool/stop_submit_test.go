package pool

import (
	"context"
	"testing"
	"time"
)

type noopTask struct{}

func (noopTask) Process() error { return nil }

func TestWorkPool_StopWakesRateLimitedSubmit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // releases Submit if it is still stuck

	wp := NewWorkPool(1, WithRateLimit(1))
	wp.Start(ctx)
	// The first token arrives after a second and later ones never come,
	// so every call below is waiting on the limiter when Stop runs.
	wp.limiter.Reset(time.Hour)

	const callers = 3
	done := make(chan bool, callers)
	for i := 0; i < callers; i++ {
		go func() { done <- wp.Submit(noopTask{}) }()
	}
	time.Sleep(50 * time.Millisecond)
	wp.Stop()

	for i := 0; i < callers; i++ {
		select {
		case accepted := <-done:
			if accepted {
				t.Fatal("Submit accepted a task after Stop")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Submit is still blocked after Stop")
		}
	}
}

func TestWorkPool_StopWakesSubmitBeforeTasksDrain(t *testing.T) {
	wp := NewWorkPool(1, WithRateLimit(1000))
	wp.Start(context.Background())

	running, release := make(chan struct{}), make(chan struct{})
	if !wp.Submit(blockingTask{running, release}) {
		t.Fatal("first Submit was refused")
	}
	<-running
	wp.limiter.Reset(time.Hour)
	select { // drop a token that arrived before the Reset
	case <-wp.limiter.C:
	default:
	}

	done := make(chan bool, 1)
	go func() { done <- wp.Submit(noopTask{}) }()
	time.Sleep(50 * time.Millisecond)
	stopped := make(chan struct{})
	go func() { wp.Stop(); close(stopped) }()

	select {
	case accepted := <-done:
		if accepted {
			t.Error("Submit accepted a task after Stop")
		}
	case <-time.After(3 * time.Second):
		t.Error("Submit waited for the running task")
	}
	close(release)
	<-stopped
}

type blockingTask struct{ running, release chan struct{} }

func (b blockingTask) Process() error {
	close(b.running)
	<-b.release
	return nil
}
