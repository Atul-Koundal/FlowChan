package retry

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	fresult "github.com/Atul-Koundal/FlowChan/result"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestFixed_AlwaysSameWait(t *testing.T) {
	strategy := Fixed(100 * time.Millisecond)
	for i := 0; i < 5; i++ {
		if strategy(i) != 100*time.Millisecond {
			t.Errorf("attempt %d: expected 100ms, got %v", i, strategy(i))
		}
	}
}

func TestExponential_Doubles(t *testing.T) {
	strategy := Exponential(100*time.Millisecond, 10*time.Second)
	expected := []time.Duration{
		100 * time.Millisecond,
		200 * time.Millisecond,
		400 * time.Millisecond,
		800 * time.Millisecond,
	}
	for i, exp := range expected {
		got := strategy(i)
		if got != exp {
			t.Errorf("attempt %d: expected %v, got %v", i, exp, got)
		}
	}
}

func TestExponential_CapsAtMax(t *testing.T) {
	strategy := Exponential(1*time.Second, 3*time.Second)
	// after several doublings it should never exceed max
	for i := 0; i < 10; i++ {
		got := strategy(i)
		if got > 3*time.Second {
			t.Errorf("attempt %d: %v exceeded max of 3s", i, got)
		}
	}
}

func TestExponentialJitter_WithinBounds(t *testing.T) {
	strategy := ExponentialJitter(100*time.Millisecond, 5*time.Second)
	for i := 0; i < 10; i++ {
		got := strategy(i)
		if got <= 0 {
			t.Errorf("attempt %d: wait must be positive, got %v", i, got)
		}
		if got > 5*time.Second {
			t.Errorf("attempt %d: %v exceeded max of 5s", i, got)
		}
	}
}

func TestDo_SuccessOnFirstAttempt(t *testing.T) {
	calls := 0
	err := Do(context.Background(), 3, Fixed(time.Millisecond), func() error {
		calls++
		return nil
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if calls != 1 {
		t.Errorf("expected 1 call, got %d", calls)
	}
}

func TestDo_RetriesUntilSuccess(t *testing.T) {
	calls := 0
	err := Do(context.Background(), 5, Fixed(time.Millisecond), func() error {
		calls++
		if calls < 3 {
			return fmt.Errorf("not yet")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if calls != 3 {
		t.Errorf("expected 3 calls, got %d", calls)
	}
}

func TestDo_ExhaustsAttempts(t *testing.T) {
	calls := 0
	err := Do(context.Background(), 3, Fixed(0), func() error {
		calls++
		return fmt.Errorf("always fails")
	})
	if err == nil {
		t.Fatal("expected error after exhausting attempts")
	}
	if calls != 3 {
		t.Errorf("expected 3 calls, got %d", calls)
	}

	var retryErr *RetryError
	if !errors.As(err, &retryErr) {
		t.Fatalf("expected RetryError, got %T", err)
	}
	if retryErr.Attempts != 3 {
		t.Errorf("expected 3 attempts in error, got %d", retryErr.Attempts)
	}
}

func TestDo_ZeroLimitAttemptsOnce(t *testing.T) {
	wantErr := errors.New("always fails")
	calls := 0
	err := Do(context.Background(), 0, Fixed(0), func() error {
		calls++
		return wantErr
	})
	if !errors.Is(err, wantErr) || calls != 1 {
		t.Fatalf("got %d calls and error %v; want one call and %v", calls, err, wantErr)
	}
}

func TestDo_RespectsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	calls := 0
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	err := Do(ctx, 10, Fixed(100*time.Millisecond), func() error {
		calls++
		return fmt.Errorf("always fails")
	})

	if err == nil {
		t.Fatal("expected error from context cancellation")
	}
	if calls > 2 {
		t.Errorf("context cancelled but still made %d calls", calls)
	}
}

func TestDoWithResult_ReturnsValue(t *testing.T) {
	val, err := DoWithResult(context.Background(), 3, Fixed(time.Millisecond),
		func() (string, error) {
			return "hello", nil
		})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if val != "hello" {
		t.Errorf("expected 'hello', got %q", val)
	}
}

func TestDoWithResult_RetriesAndReturns(t *testing.T) {
	attempts := 0
	val, err := DoWithResult(context.Background(), 5, Fixed(time.Millisecond),
		func() (int, error) {
			attempts++
			if attempts < 3 {
				return 0, fmt.Errorf("not ready")
			}
			return 42, nil
		})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if val != 42 {
		t.Errorf("expected 42, got %d", val)
	}
}

func TestStream_RetriesAndEmitsSuccess(t *testing.T) {
	in := make(chan int, 3)
	in <- 1
	in <- 2
	in <- 3
	close(in)

	attempts := make(map[int]int)

	out := Stream(context.Background(), in, 3, Fixed(time.Millisecond),
		func(ctx context.Context, n int) (int, error) {
			attempts[n]++
			if attempts[n] < 2 {
				return 0, fmt.Errorf("not ready")
			}
			return n * 2, nil
		})

	var results []int
	var errs []error
	for r := range out {
		if r.IsErr() {
			errs = append(errs, r.Err)
		} else {
			results = append(results, r.Value)
		}
	}

	if len(errs) != 0 {
		t.Errorf("expected no errors, got %d", len(errs))
	}
	if len(results) != 3 {
		t.Errorf("expected 3 results, got %d", len(results))
	}
}

func TestStream_EmitsErrorAfterExhaustion(t *testing.T) {
	in := make(chan int, 2)
	in <- 1
	in <- 2
	close(in)

	attempts := make(map[int]int)
	wantErr := errors.New("always fails")
	out := Stream(context.Background(), in, 4, Fixed(0),
		func(ctx context.Context, n int) (int, error) {
			attempts[n]++
			return 0, wantErr
		})

	var errCount int
	for r := range out {
		var retryErr *RetryError
		if errors.As(r.Err, &retryErr) && errors.Is(r.Err, wantErr) && retryErr.Attempts == 4 {
			errCount++
		} else {
			t.Errorf("got %v; want RetryError with four attempts wrapping %v", r.Err, wantErr)
		}
	}

	if errCount != 2 {
		t.Errorf("expected 2 errors, got %d", errCount)
	}
	for _, n := range []int{1, 2} {
		if attempts[n] != 4 {
			t.Errorf("item %d: got %d calls, want 4", n, attempts[n])
		}
	}
}

func TestStreamWithDLQ_RoutesFailuresToDLQ(t *testing.T) {
	in := make(chan int, 4)
	in <- 1
	in <- 2
	in <- 3
	in <- 4
	close(in)

	out, dlq := StreamWithDLQ(context.Background(), in, 2,
		Fixed(time.Millisecond),
		func(ctx context.Context, n int) (int, error) {
			if n%2 == 0 {
				return 0, fmt.Errorf("even numbers fail")
			}
			return n * 2, nil
		})

	var results []int
	var failed []int

	// drain both concurrently - they must be consumed in parallel
	// because the producer writes to both channels
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for r := range out {
			results = append(results, r.Value)
		}
	}()

	go func() {
		defer wg.Done()
		for f := range dlq {
			failed = append(failed, f.Item)
		}
	}()

	wg.Wait()

	if len(results) != 2 {
		t.Errorf("expected 2 successful results, got %d", len(results))
	}
	if len(failed) != 2 {
		t.Errorf("expected 2 dead letter items, got %d", len(failed))
	}
}

func TestStreamWithDLQ_AllSucceed(t *testing.T) {
	in := make(chan int, 3)
	in <- 1
	in <- 2
	in <- 3
	close(in)

	out, dlq := StreamWithDLQ(context.Background(), in, 2,
		Fixed(time.Millisecond),
		func(ctx context.Context, n int) (int, error) {
			return n * 2, nil
		})

	var results, failed int
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for range out {
			results++
		}
	}()

	go func() {
		defer wg.Done()
		for range dlq {
			failed++
		}
	}()

	wg.Wait()

	if results != 3 {
		t.Errorf("expected 3 results, got %d", results)
	}
	if failed != 0 {
		t.Errorf("expected 0 dead letter items, got %d", failed)
	}
}

func TestDo_CancellationDuringFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		attempts  int
		retryable ShouldRetryFunc
	}{
		{"final attempt", 1, AlwaysRetry},
		{"non-retryable", 3, NeverRetry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			want := errors.New("failed")
			calls := 0
			err := Do(ctx, tc.attempts, nil, func() error {
				calls++
				cancel()
				return want
			}, tc.retryable)
			if !errors.Is(err, context.Canceled) || !errors.Is(err, want) || calls != 1 {
				t.Fatalf("got %v after %d calls; want cancellation and failure after one call", err, calls)
			}
		})
	}
}

func TestDo_CancellationDuringRetryPredicate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	want := errors.New("failed")
	calls := 0
	err := Do(ctx, 3, nil, func() error {
		calls++
		return want
	}, func(error) bool {
		cancel()
		return false
	})
	if !errors.Is(err, context.Canceled) || !errors.Is(err, want) || calls != 1 {
		t.Fatalf("got %v after %d calls; want cancellation and failure after one call", err, calls)
	}
}

func TestDo_FinalAttemptCancellationPreservesRetryError(t *testing.T) {
	for _, where := range []string{"callback", "predicate"} {
		t.Run(where, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			last := errors.New("last failure")
			attempts := 0
			err := Do(ctx, 3, nil, func() error {
				attempts++
				if attempts == 3 && where == "callback" {
					cancel()
				}
				return last
			}, func(error) bool {
				if attempts == 3 && where == "predicate" {
					cancel()
				}
				return true
			})
			var re *RetryError
			if !errors.As(err, &re) || re.Attempts != 3 || re.Last != last || attempts != 3 || !errors.Is(err, context.Canceled) || !errors.Is(err, last) {
				t.Fatalf("got %v after %d calls; want cancellation and RetryError(3, last failure)", err, attempts)
			}
		})
	}
}

func TestDo_NonFinalCancellationSkipsBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	last := errors.New("failed")
	calls, backoffs := 0, 0
	err := Do(ctx, 3, func(int) time.Duration {
		backoffs++
		return 0
	}, func() error {
		calls++
		cancel()
		return last
	})
	var re *RetryError
	if calls != 1 || backoffs != 0 || errors.As(err, &re) || !errors.Is(err, context.Canceled) || !errors.Is(err, last) {
		t.Fatalf("got %v after %d calls and %d backoffs; want cancellation with last failure before exhaustion", err, calls, backoffs)
	}
}

func TestDo_EarlyExitReportsAttemptCount(t *testing.T) {
	last := errors.New("failed")
	for _, scenario := range []string{
		"already canceled",
		"canceled in fn",
		"canceled during backoff",
		"panic in fn",
		"panic in predicate",
		"panic in backoff",
	} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls, want := 0, 2
			wantCanceled, wantPanic := false, false
			switch scenario {
			case "already canceled":
				want = 0
				cancel()
				fallthrough
			case "canceled in fn", "canceled during backoff":
				wantCanceled = true
			default:
				wantPanic = true
			}

			err := Do(ctx, 5, func(int) time.Duration {
				if calls == 2 {
					switch scenario {
					case "canceled during backoff":
						cancel()
						return time.Hour
					case "panic in backoff":
						panic("backoff")
					}
				}
				return 0
			}, func() error {
				calls++
				if calls == 2 {
					switch scenario {
					case "canceled in fn":
						cancel()
					case "panic in fn":
						panic(last)
					}
				}
				return last
			}, func(error) bool {
				if calls == 2 && scenario == "panic in predicate" {
					panic("predicate")
				}
				return true
			})

			var counted interface{ AttemptCount() int }
			if !errors.As(err, &counted) || calls != want || counted.AttemptCount() != calls {
				t.Fatalf("got %v after %d calls; want error reporting %d attempts", err, calls, want)
			}
			if errors.Is(err, context.Canceled) != wantCanceled || errors.Is(err, last) != (want > 0) {
				t.Fatalf("unexpected causes: %v", err)
			}
			var pe *fresult.PanicError
			if errors.As(err, &pe) != wantPanic {
				t.Fatalf("unexpected panic status: %v", err)
			}
		})
	}
}
