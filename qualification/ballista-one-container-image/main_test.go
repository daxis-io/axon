package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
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

func TestRelayIgnoresProxy(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://proxy.invalid:80")
	t.Setenv("NO_PROXY", "")
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "direct")
	}))
	defer peer.Close()
	client := outbound()
	dial := &net.Dialer{}
	client.Transport.(*http.Transport).DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address != "axon-leaf.internal:80" {
			t.Errorf("dial went to %q", address)
		}
		return dial.DialContext(ctx, network, peer.Listener.Addr().String())
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	s := &service{query: ctx, failQuery: cancel, upstream: scanURL, http: client}
	req := httptest.NewRequest("POST", "/scan", strings.NewReader("{}"))
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	s.scan(res, req)
	if res.Code != 200 || res.Body.String() != "direct" {
		t.Fatalf("unexpected direct reply: %d", res.Code)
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
