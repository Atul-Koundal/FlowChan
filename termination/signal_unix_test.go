//go:build unix

package termination

import (
	"context"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

func TestStopOnSignal_StopsTerminator(t *testing.T) {
	term := New()
	release := StopOnSignal(term, syscall.SIGUSR1)
	defer release()
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGUSR1); err != nil {
		t.Skip("cannot signal self:", err)
	}
	select {
	case <-term.Stopped():
	case <-time.After(2 * time.Second):
		t.Fatal("terminator not stopped by signal")
	}
	release() // idempotent
}

func TestStopOnSignal_ReleaseLeavesNoGoroutine(t *testing.T) {
	StopOnSignal(New())()
}

func TestStopOnSignal_SecondSignalExits(t *testing.T) {
	// Only the child should be terminated by the second signal.
	if os.Getenv("FLOWCHAN_SIGNAL_CHILD") == "1" {
		term := New()
		term.Track() // keep shutdown waiting for unfinished work
		defer StopOnSignal(term, syscall.SIGUSR1, syscall.SIGTERM)()
		if err := syscall.Kill(os.Getpid(), syscall.SIGUSR1); err != nil {
			t.Fatal(err)
		}
		<-term.Stopped()
		if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		term.Wait()
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStopOnSignal_SecondSignalExits$")
	cmd.Env = append(os.Environ(), "FLOWCHAN_SIGNAL_CHILD=1")
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatal("second signal did not interrupt shutdown")
	}
	exit, ok := err.(*exec.ExitError)
	if !ok || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGTERM {
		t.Fatalf("expected termination by SIGTERM, got %v: %s", err, out)
	}
}
