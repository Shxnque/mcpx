package stdio

import (
	"context"
	"strings"
	"testing"
	"time"
)

// bigCall is a request far larger than a pipe buffer, so writing it to a
// server that is not reading its stdin cannot complete.
func bigCall() []byte {
	return []byte(`{"jsonrpc":"2.0","id":7,"method":"echo","params":"` + strings.Repeat("a", 1<<20) + `"}`)
}

// deafClient returns a client whose server has stopped reading stdin.
func deafClient(t *testing.T, requestTimeout time.Duration) *Client {
	t.Helper()
	cfg := helperConfig(t)
	cfg.RequestTimeout = requestTimeout
	c := NewClient("deaf", cfg)
	t.Cleanup(func() { c.Close() })
	initialize(t, c)
	call(t, c, `{"jsonrpc":"2.0","id":2,"method":"test/deaf"}`) // the reply means it is now deaf
	return c
}

// errWithin waits for a call's result and fails the test if none comes in d.
func errWithin(t *testing.T, what string, done <-chan error, d time.Duration) {
	t.Helper()
	select {
	case err := <-done:
		if err == nil {
			t.Errorf("%s: no error from a server that does not read its stdin", what)
		}
	case <-time.After(d):
		t.Fatalf("%s still blocked after %s", what, d)
	}
}

// waitPending returns once a call is registered and its write has had time to
// fill the pipe and block (the write follows the registration at once).
func waitPending(t *testing.T, c *Client) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		c.pmu.Lock()
		n := len(c.pending)
		c.pmu.Unlock()
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("call never became pending")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
}

// A server that stops reading stdin must not block a call past
// request_timeout, nor the calls queued behind it (issue #179).
func TestCallToServerNotReadingStdinTimesOut(t *testing.T) {
	c := deafClient(t, 300*time.Millisecond)

	bigDone := make(chan error, 1)
	go func() { _, err := c.Call(context.Background(), bigCall()); bigDone <- err }()
	waitPending(t, c) // so the small call queues behind the blocked write
	smallDone := make(chan error, 1)
	go func() {
		_, err := c.Call(context.Background(), []byte(`{"jsonrpc":"2.0","id":8,"method":"test/hang"}`))
		smallDone <- err
	}()
	errWithin(t, "big Call", bigDone, 5*time.Second)
	errWithin(t, "small Call behind it", smallDone, 5*time.Second)

	// The stuck server was stopped, so the client recovers with a fresh one.
	deadline := time.Now().Add(10 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := c.Call(ctx, []byte(`{"jsonrpc":"2.0","id":9,"method":"test/initCount"}`))
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("client did not recover after the stuck server was stopped: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Close must stop a server even while a write to it is blocked, without
// waiting for that write's request_timeout (issue #179).
func TestCloseWhileWriteBlocked(t *testing.T) {
	c := deafClient(t, time.Minute)

	done := make(chan error, 1)
	go func() { _, err := c.Call(context.Background(), bigCall()); done <- err }()
	waitPending(t, c)

	closeWithin(t, c, shutdownGrace+3*time.Second)
	errWithin(t, "Call during Close", done, 5*time.Second)
}

// Notify writes under the same lock and must be bounded the same way.
func TestNotifyToServerNotReadingStdinTimesOut(t *testing.T) {
	c := deafClient(t, 300*time.Millisecond)
	note := []byte(`{"jsonrpc":"2.0","method":"notifications/progress","params":"` + strings.Repeat("a", 1<<20) + `"}`)
	done := make(chan error, 1)
	go func() { done <- c.Notify(note) }()
	errWithin(t, "Notify", done, 5*time.Second)
}

// A server that reads slowly but steadily is healthy: the bound is on a write
// that makes no progress, not on how long the whole write takes.
func TestSlowButSteadyReaderIsNotKilled(t *testing.T) {
	cfg := helperConfig(t)
	cfg.Env["MCPX_STDIO_SLOW_STDIN"] = "1"
	cfg.RequestTimeout = 400 * time.Millisecond
	c := NewClient("slow", cfg)
	t.Cleanup(func() { c.Close() })

	// 512 KiB at 8 KiB per 20ms takes over a second, far past request_timeout.
	body := []byte(`{"jsonrpc":"2.0","id":1,"method":"test/len","params":"` + strings.Repeat("a", 512<<10) + `"}`)
	start := time.Now()
	resp, err := c.Call(context.Background(), body)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Call to a slow but steady reader failed after %s: %v", elapsed, err)
	}
	if !strings.Contains(string(resp), `"result":524290`) {
		t.Errorf("server did not get the whole request: %.200s", resp)
	}
	if elapsed <= cfg.RequestTimeout {
		t.Fatalf("write took %s, not longer than request_timeout %s: the test proves nothing", elapsed, cfg.RequestTimeout)
	}
}
