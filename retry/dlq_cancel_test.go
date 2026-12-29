package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestStreamWithDLQ_CancelledItemIsNotDeadLettered(t *testing.T) {
	for i := 0; i < 100; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		in := make(chan int, 1)
		in <- 7

		out, dlq := StreamWithDLQ(ctx, in, 5, Fixed(time.Hour),
			func(context.Context, int) (int, error) {
				cancel()
				return 0, errors.New("transient")
			})

		for failed := range dlq {
			t.Fatalf("run %d: interrupted item reached the DLQ: %+v", i, failed)
		}
		for r := range out {
			t.Fatalf("run %d: unexpected output: %+v", i, r)
		}
	}
}
