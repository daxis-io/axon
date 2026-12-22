package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestRelay(t *testing.T) {
	for _, tc := range []struct {
		name, method, path, response  string
		upstreamStatus, status, calls int
	}{
		{"strips headers", "POST", "/scan", "reply", 200, 200, 1},
		{"wrong method", "GET", "/scan", "", 200, 404, 0},
		{"wrong path", "POST", "/scan?target=other", "", 200, 404, 0},
		{"no redirect", "POST", "/scan", "", 307, 502, 1},
		{"oversize response", "POST", "/scan", strings.Repeat("x", maxScan+1), 200, 502, 1},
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
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader("{}"))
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
