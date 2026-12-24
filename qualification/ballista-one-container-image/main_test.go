package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestRelay(t *testing.T) {
	for _, tc := range []struct {
		name, method, path, response, body string
		upstreamStatus, status, calls      int
	}{
		{"strips headers", "POST", "/scan", "reply", "{}", 200, 200, 1},
		{"wrong method", "GET", "/scan", "", "{}", 200, 404, 0},
		{"wrong path", "POST", "/scan?target=other", "", "{}", 200, 404, 0},
		{"no redirect", "POST", "/scan", "", "{}", 307, 502, 1},
		{"oversize response", "POST", "/scan", strings.Repeat("x", maxScan+1), "{}", 200, 502, 1},
		{"oversize request", "POST", "/scan", "", strings.Repeat("x", maxScan+1), 200, 400, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path != "/scan" || r.Header.Get("X-Leaf-Shared-Secret") != "" ||
					r.Header.Get("Authorization") != "" || r.Header.Get("Idempotency-Key") != "" {
					t.Error("inbound routing or headers reached upstream")
				}
				got, _ := io.ReadAll(r.Body)
				if string(got) != "{}" {
					t.Error("wrong body")
				}
				w.Header().Set("Location", "/unexpected")
				w.WriteHeader(tc.upstreamStatus)
				io.WriteString(w, tc.response)
			}))
			defer upstream.Close()
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			s := &service{query: ctx, failQuery: cancel, upstream: upstream.URL + "/scan", http: outbound()}
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Leaf-Shared-Secret", "offline-fixture")
			req.Header.Set("Authorization", "synthetic")
			req.Header.Set("Idempotency-Key", "synthetic")
			res := httptest.NewRecorder()
			s.scan(res, req)
			if res.Code != tc.status || int(calls.Load()) != tc.calls {
				t.Fatalf("status=%d calls=%d", res.Code, calls.Load())
			}
			if tc.status == 200 && res.Body.String() != tc.response {
				t.Fatal("wrong reply")
			}
			if tc.status == 502 && context.Cause(ctx) != scanFailed {
				t.Fatal("failed scan did not stop the query")
			}
		})
	}
}

func TestRelayUpstreamTimeout(t *testing.T) {
	release := make(chan struct{})
	peer := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		<-release
	}))
	defer peer.Close()
	defer close(release)

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	s := &service{query: ctx, failQuery: cancel, upstream: peer.URL + "/scan", http: outbound()}
	req := httptest.NewRequest("POST", "/scan", strings.NewReader("{}"))
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	now := time.Now()
	s.scan(res, req)
	if elapsed := time.Since(now); elapsed < scanLimit || elapsed > scanLimit+3*time.Second {
		t.Fatalf("unexpected upstream timeout: %v", elapsed)
	}
	if res.Code != 504 || context.Cause(ctx) != scanDeadline {
		t.Fatalf("status=%d cause=%v", res.Code, context.Cause(ctx))
	}
}

func TestChildDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name         string
		status       syscall.WaitStatus
		requested    syscall.Signal
		body         string
		exit, reason string
	}{
		{"exit status", 1 << 8, 0, "", "exit_status", "client_exit_status"},
		{"unexpected signal", syscall.WaitStatus(syscall.SIGKILL), 0, "", "signal", "client_signal"},
		{"output mismatch", 0, 0, "invalid", "ok", "client_output_mismatch"},
		{"fixture output", 0, 0, fixtureResult, "ok", "ok"},
		{"normal term", syscall.WaitStatus(syscall.SIGTERM), syscall.SIGTERM, "", "terminated", "client_signal"},
		{"requested kill", syscall.WaitStatus(syscall.SIGKILL), syscall.SIGKILL, "", "killed", "client_signal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exit := childExit(tc.status, tc.requested)
			code, reason := clientOutcome(exit, []byte(tc.body))
			wantCode := 502
			if tc.reason == "ok" {
				wantCode = 200
			}
			if exit != tc.exit || reason != tc.reason || code != wantCode {
				t.Fatalf("exit=%s result=%d %s", exit, code, reason)
			}
		})
	}
}

func TestConcurrentFirstStarts(t *testing.T) {
	null, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer null.Close()
	// A missing child executable exercises admission without launching Ballista.
	s := &service{
		ctx:   context.Background(),
		ready: true,
		procs: &children{live: make(map[int]*child), null: null, program: filepath.Join(t.TempDir(), "missing")},
	}
	const callers = 64
	start := make(chan struct{})
	results := make(chan int, callers)
	var ready sync.WaitGroup
	ready.Add(callers)
	for range callers {
		go func() {
			req := httptest.NewRequest("POST", "/query", nil)
			res := httptest.NewRecorder()
			ready.Done()
			<-start
			s.api(res, req)
			results <- res.Code
		}()
	}
	ready.Wait()
	close(start)
	accepted := 0
	for range callers {
		switch code := <-results; code {
		case 202:
			accepted++
		case 409:
		default:
			t.Errorf("unexpected start status %d", code)
		}
	}
	if accepted != 1 {
		t.Fatalf("got %d accepted starts, want one", accepted)
	}
}

func TestCollectShutdownWithLiveClient(t *testing.T) {
	lifetime, shutdown := context.WithCancelCause(context.Background())
	query, cancelQuery := context.WithCancelCause(lifetime)
	s := &service{ctx: lifetime, query: query, failQuery: cancelQuery, client: &child{done: make(chan struct{})}}
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer write.Close()
	shutdown(errors.New("signal shutdown"))
	s.collect(read, func() {})
	if s.status != 503 || s.result != `{"reason":"shutdown"}` {
		t.Fatalf("status=%d result=%s", s.status, s.result)
	}
}

func TestRegistered(t *testing.T) {
	const executor = `{"id":"ax-e1","specification":{"vcores":1}}`
	for _, tc := range []struct {
		name, body string
		want       bool
	}{
		{"registered", "[" + executor + "]", true},
		{"no executor", "[]", false},
		{"wrong ID", `[{"id":"ax-e2","specification":{"vcores":1}}]`, false},
		{"two executors", "[" + executor + "," + executor + "]", false},
		{"wrong vcores", `[{"id":"ax-e1","specification":{"vcores":2}}]`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := registered([]byte(tc.body)); got != tc.want {
				t.Fatalf("registered=%v, want %v", got, tc.want)
			}
		})
	}
}
