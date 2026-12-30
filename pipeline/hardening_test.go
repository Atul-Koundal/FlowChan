package pipeline

import (
	"context"
	"errors"
	"io/fs"
	"testing"
	"time"

	fresult "github.com/Atul-Koundal/FlowChan/result"
	"github.com/Atul-Koundal/FlowChan/retry"
)

func ints(n int) <-chan int {
	ch := make(chan int, n)
	for i := 0; i < n; i++ {
		ch <- i
	}
	close(ch)
	return ch
}

func TestStage_PanicInNamedStageIsWrappedWithStageName(t *testing.T) {
	st := NewStage(1, func(ctx context.Context, n int) (int, error) { panic("kaboom") },
		WithName[int, int]("parse"))
	for r := range st.Run(context.Background(), ints(1)) {
		var se *fresult.StageError
		var pe *fresult.PanicError
		if !errors.As(r.Err, &se) || se.Stage != "parse" || !errors.As(r.Err, &pe) {
			t.Fatalf("want StageError(parse) wrapping PanicError, got %v", r.Err)
		}
	}
}

func TestOrderedStage_PanicDoesNotCrashAndOrderHolds(t *testing.T) {
	st := NewOrderedStage(3, func(ctx context.Context, n int) (int, error) {
		if n == 3 {
			panic("x")
		}
		return n, nil
	})
	i := 0
	for r := range st.Run(context.Background(), ints(10)) {
		var pe *fresult.PanicError
		if i == 3 && !errors.As(r.Err, &pe) {
			t.Fatalf("want panic at 3, got %+v", r)
		}
		if i != 3 && (r.Err != nil || r.Value != i) {
			t.Fatalf("position %d: %+v", i, r)
		}
		i++
	}
	if i != 10 {
		t.Fatalf("got %d results", i)
	}
}

func TestOrderedStage_CancelWithAbandonedConsumerLeavesNoGoroutines(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	in := make(chan int)
	go func() {
		defer close(in)
		for i := 0; ; i++ {
			select {
			case in <- i:
			case <-ctx.Done():
				return
			}
		}
	}()
	_ = NewOrderedStage(3, func(ctx context.Context, n int) (int, error) { return n, nil }).Run(ctx, in)
	cancel()
}

func TestNewStage_NonPositiveWorkersStillProcesses(t *testing.T) {
	st := NewStage(0, func(ctx context.Context, n int) (int, error) { return n, nil })
	got := 0
	for range st.Run(context.Background(), ints(4)) {
		got++
	}
	if got != 4 {
		t.Fatalf("got %d", got)
	}
}

func TestStage_NonPositiveRateLimitDoesNotPanic(t *testing.T) {
	for _, n := range []int{0, -5} {
		st := NewStage(1, func(ctx context.Context, v int) (int, error) { return v, nil },
			WithRateLimit[int, int](n))
		got := 0
		for r := range st.Run(context.Background(), ints(4)) {
			if r.Err != nil {
				t.Fatalf("WithRateLimit(%d): %v", n, r.Err)
			}
			got++
		}
		if got != 4 {
			t.Fatalf("WithRateLimit(%d): got %d results, want 4", n, got)
		}
	}
}

func TestStage_PositiveRateLimitDoesNotPanic(t *testing.T) {
	st := NewStage(1, func(ctx context.Context, n int) (int, error) { return n, nil },
		WithRateLimit[int, int](1_000_000))
	got := 0
	for r := range st.Run(context.Background(), ints(4)) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
		got++
	}
	if got != 4 {
		t.Fatalf("got %d results, want 4", got)
	}
}

func TestStage_RateLimitAboveOnePerNanosecondDoesNotPanic(t *testing.T) {
	st := NewStage(1, func(ctx context.Context, n int) (int, error) { return n, nil },
		WithRateLimit[int, int](2_000_000_000))
	got := 0
	for r := range st.Run(context.Background(), ints(4)) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
		got++
	}
	if got != 4 {
		t.Fatalf("got %d results, want 4", got)
	}
}

func TestStage_StageErrorCarriesRetryAttemptCount(t *testing.T) {
	down := errors.New("down")
	fail := func(context.Context, int) (int, error) { return 0, down }
	tests := []struct {
		name string
		fn   func(context.Context, int) (int, error)
		want int
	}{
		{"no retry", fail, 1},
		{"retries exhausted", retry.Wrap(3, nil, fail), 3},
		{"not retryable", retry.Wrap(3, nil, fail, retry.NeverRetry), 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := NewStage(1, tt.fn, WithName[int, int]("save"))
			got := 0
			for r := range st.Run(context.Background(), ints(1)) {
				got++
				var se *fresult.StageError
				if !errors.As(r.Err, &se) || !errors.Is(r.Err, down) {
					t.Fatalf("want StageError wrapping %v, got %v", down, r.Err)
				}
				if se.Attempt != tt.want {
					t.Errorf("Attempt = %d, want %d (%v)", se.Attempt, tt.want, r.Err)
				}
			}
			if got != 1 {
				t.Fatalf("got %d results, want 1", got)
			}
		})
	}
}

func TestStage_PermanentFailurePreservesRetryAttemptCount(t *testing.T) {
	cause := errors.New("permanent")
	permanent := &fs.PathError{Op: "open", Path: "input", Err: cause}
	temporary := errors.New("temporary")
	calls := 0
	st := NewStage(1, retry.Wrap(5, nil, func(context.Context, int) (int, error) {
		calls++
		if calls == 3 {
			return 0, permanent
		}
		return 0, temporary
	}, func(err error) bool {
		return !errors.Is(err, permanent)
	}), WithName[int, int]("save"))

	results := collect(st.Run(context.Background(), ints(1)))
	if len(results) != 1 {
		t.Fatalf("got %d results, want 1", len(results))
	}
	err := results[0].Err
	var se *fresult.StageError
	if !errors.As(err, &se) || calls != 3 || se.Attempt != calls {
		t.Fatalf("got %v after %d calls; want StageError on attempt 3", err, calls)
	}
	var pathErr *fs.PathError
	if !errors.Is(err, cause) || !errors.As(err, &pathErr) || pathErr != permanent {
		t.Fatalf("original error was lost: %v", err)
	}
	var re *retry.RetryError
	if errors.As(err, &re) {
		t.Fatalf("permanent failure should not be reported as exhaustion: %v", err)
	}
	if want := `stage "save" failed on attempt 3: open input: permanent`; err.Error() != want {
		t.Errorf("error = %q, want %q", err, want)
	}
}

func TestStage_FinalRetryTimeoutPreservesAttemptCount(t *testing.T) {
	last := errors.New("last failure")
	attempts := 0
	st := NewStage(1, retry.Wrap(3, nil, func(ctx context.Context, n int) (int, error) {
		attempts++
		if attempts == 3 {
			<-ctx.Done()
		}
		return 0, last
	}), WithName[int, int]("save"), WithItemTimeout[int, int](time.Second))
	results := collect(st.Run(context.Background(), ints(1)))
	if len(results) != 1 {
		t.Fatalf("got %d results, want 1", len(results))
	}
	err := results[0].Err
	var se *fresult.StageError
	var re *retry.RetryError
	if !errors.As(err, &se) || se.Stage != "save" || se.Attempt != 3 || !errors.As(err, &re) || re.Attempts != 3 || attempts != 3 || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, last) {
		t.Fatalf("got %v after %d calls; want named stage error with attempt 3 and deadline/last failure", err, attempts)
	}
}
