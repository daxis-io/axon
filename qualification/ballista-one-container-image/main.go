package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

const (
	program       = "/opt/axon/bin/axon-ballista-spike"
	schedulerPort = "15000"
	executorID    = "ax-e1"
	flightPort    = "15001"
	grpcPort      = "15002"
	relayPort     = "15003"
	scanURL       = "http://axon-leaf.internal/scan"
	startupLimit  = 55 * time.Second
	queryLimit    = 35 * time.Second
	scanLimit     = 10500 * time.Millisecond
	resultGrace   = 2 * time.Second
	maxScan       = 72 << 10
	// The sealed client emits this only after checking Arrow types and every row.
	fixtureResult = `{"rows":[[null,1000,1,1],["north",20000,2,2],["west",null,1,0]],"schema":[["region","Utf8",true],["revenue_cents","Int64",true],["row_count","Int64",false],["amount_count","Int64",false]]}`
)

var (
	boot         = time.Now()
	scanFailed   = errors.New("scan_failed")
	scanDeadline = errors.New("scan_deadline")
)

func event(name, role, reason string) {
	line, _ := json.Marshal(struct {
		Event     string `json:"event"`
		Role      string `json:"role"`
		Reason    string `json:"reason"`
		ElapsedMS int64  `json:"elapsed_ms"`
	}{name, role, reason, time.Since(boot).Milliseconds()})
	os.Stdout.Write(append(line, '\n'))
}

type child struct {
	pid       int
	role      string
	done      chan struct{}
	requested syscall.Signal
	exit      string
}

// One waiter owns all wait4 calls so PID 1 also reaps adopted descendants.
// Start and wait share the lock so even a child that exits immediately is owned.
type children struct {
	mu      sync.Mutex
	live    map[int]*child
	null    *os.File
	program string
}

func (p *children) start(out *os.File, role string, args ...string) (*child, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	proc, err := os.StartProcess(p.program, append([]string{p.program, role}, args...), &os.ProcAttr{
		Dir:   "/",
		Env:   []string{"HOME=/", "TMPDIR=/tmp", "SSL_CERT_FILE=/opt/axon/ca.pem", "RUST_LOG=off"},
		Files: []*os.File{p.null, out, p.null},
		Sys:   &syscall.SysProcAttr{Setpgid: true},
	})
	if err != nil {
		return nil, err
	}
	c := &child{pid: proc.Pid, role: role, done: make(chan struct{})}
	proc.Release()
	p.live[c.pid] = c
	event("started", role, "ok")
	return c, nil
}

func (p *children) reap() {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for range tick.C {
		p.mu.Lock()
		for {
			var status syscall.WaitStatus
			pid, err := syscall.Wait4(-1, &status, syscall.WNOHANG, nil)
			if err == syscall.EINTR {
				continue
			}
			if pid <= 0 || err != nil {
				break
			}
			if c := p.live[pid]; c != nil {
				delete(p.live, pid)
				c.exit = childExit(status, c.requested)
				event("exited", c.role, c.exit)
				close(c.done)
			}
		}
		p.mu.Unlock()
	}
}

func childExit(status syscall.WaitStatus, requested syscall.Signal) string {
	if status.Signaled() {
		switch {
		case status.Signal() == syscall.SIGTERM && requested == syscall.SIGTERM:
			return "terminated"
		case status.Signal() == syscall.SIGKILL && requested == syscall.SIGKILL:
			return "killed"
		default:
			return "signal"
		}
	}
	if status.Exited() && status.ExitStatus() == 0 {
		return "ok"
	}
	return "exit_status"
}

func (p *children) signal(c *child, s syscall.Signal, reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.live[c.pid] == c {
		event("stop", c.role, reason)
		if syscall.Kill(-c.pid, s) == nil {
			c.requested = s
		}
	}
}

// Each role gets one bounded grace interval and one bounded reap interval.
func (p *children) stop(c *child) {
	if c == nil {
		return
	}
	p.signal(c, syscall.SIGTERM, "term")
	select {
	case <-c.done:
		return
	case <-time.After(time.Second):
	}
	p.signal(c, syscall.SIGKILL, "kill")
	select {
	case <-c.done:
	case <-time.After(250 * time.Millisecond):
	}
}

type service struct {
	mu                          sync.Mutex
	procs                       *children
	ctx                         context.Context
	scheduler, executor, client *child
	ready                       bool
	query                       context.Context
	failQuery                   context.CancelCauseFunc
	result                      string
	status                      int
	upstream                    string
	http                        *http.Client
}

func reply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	io.WriteString(w, body+"\n")
}

func (s *service) api(w http.ResponseWriter, r *http.Request) {
	if r.ContentLength != 0 {
		reply(w, 400, `{"reason":"body_refused"}`)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case r.Method == "GET" && r.RequestURI == "/healthz":
		if s.ready && s.ctx.Err() == nil {
			reply(w, 200, `{"status":"ready"}`)
		} else {
			reply(w, 503, `{"reason":"not_ready"}`)
		}
	case r.Method == "POST" && r.RequestURI == "/query":
		switch {
		case s.query != nil:
			reply(w, 409, `{"reason":"already_started"}`)
		case !s.ready || s.ctx.Err() != nil:
			reply(w, 503, `{"reason":"not_ready"}`)
		default:
			s.beginQuery()
			reply(w, 202, `{"status":"accepted"}`)
		}
	case r.Method == "GET" && r.RequestURI == "/result":
		switch {
		case s.query == nil:
			reply(w, 404, `{"reason":"not_started"}`)
		case s.status == 0:
			reply(w, 202, `{"status":"running"}`)
		default:
			reply(w, s.status, s.result)
		}
	default:
		reply(w, 404, `{"reason":"route_refused"}`)
	}
}

func (s *service) beginQuery() {
	deadline, cancel := context.WithTimeout(s.ctx, queryLimit)
	s.query, s.failQuery = context.WithCancelCause(deadline)
	read, write, err := os.Pipe()
	if err != nil {
		cancel()
		s.finish(502, "client_start")
		return
	}
	s.client, err = s.procs.start(write, "client", schedulerPort)
	write.Close()
	if err != nil {
		read.Close()
		cancel()
		s.finish(502, "client_start")
		return
	}
	go s.collect(read, cancel)
}

func (s *service) finish(status int, reason string) {
	s.status = status
	s.failQuery(nil)
	s.result = `{"reason":"` + reason + `"}`
	if status == 200 {
		s.result = fixtureResult
	}
	event("result", "client", reason)
}

func (s *service) collect(read *os.File, cancel context.CancelFunc) {
	defer cancel()
	output := make(chan []byte, 1)
	go func() {
		defer read.Close()
		body, err := io.ReadAll(io.LimitReader(read, 4097))
		if err != nil {
			body = nil
		}
		output <- body
	}()
	select {
	case <-s.client.done:
	case <-s.query.Done():
		if s.ctx.Err() == nil {
			s.procs.signal(s.client, syscall.SIGKILL, "kill")
		}
	}
	var body []byte
	select {
	case body = <-output:
	case <-s.query.Done():
		read.Close()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch context.Cause(s.query) {
	case scanFailed:
		s.finish(502, "scan_failed")
	case scanDeadline:
		s.finish(504, "scan_deadline")
	case context.DeadlineExceeded:
		s.finish(504, "query_deadline")
	default:
		if s.query.Err() != nil {
			s.finish(503, "shutdown")
			return
		}
		// A live query can only reach here after the first select observed the exit.
		<-s.client.done
		s.finish(clientOutcome(s.client.exit, body))
	}
}

func clientOutcome(exit string, body []byte) (int, string) {
	switch exit {
	case "ok":
		if bytes.Equal(bytes.TrimSpace(body), []byte(fixtureResult)) {
			return 200, "ok"
		}
		return 502, "client_output_mismatch"
	case "exit_status":
		return 502, "client_exit_status"
	default:
		return 502, "client_signal"
	}
}

// Keep the validated result available briefly while admission is closed.
func (s *service) childLost(role string) (string, string) {
	s.mu.Lock()
	s.ready = false
	finished := s.status == 200
	s.mu.Unlock()
	if finished && s.ctx.Err() == nil {
		event("degraded", role, "result_retained")
		select {
		case <-s.ctx.Done():
		case <-time.After(resultGrace):
		}
	}
	return role, "child_lost"
}

func limited(r io.Reader, cap int64) ([]byte, bool) {
	body, err := io.ReadAll(io.LimitReader(r, cap+1))
	return body, err == nil && int64(len(body)) <= cap
}

func (s *service) scan(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" || r.RequestURI != "/scan" {
		reply(w, 404, `{"reason":"route_refused"}`)
		return
	}
	if r.Header.Get("Content-Type") != "application/json" || r.ContentLength <= 0 || r.ContentLength > maxScan {
		reply(w, 400, `{"reason":"invalid_scan_body"}`)
		return
	}
	s.mu.Lock()
	query, fail := s.query, s.failQuery
	s.mu.Unlock()
	if query == nil || query.Err() != nil {
		reply(w, 503, `{"reason":"query_inactive"}`)
		return
	}
	ctx, cancel := context.WithTimeout(query, scanLimit)
	defer cancel()
	body, ok := limited(r.Body, maxScan)
	if !ok {
		fail(scanFailed)
		reply(w, 400, `{"reason":"invalid_scan_body"}`)
		return
	}
	// Rebuild the request from scratch. No incoming headers can cross the boundary.
	req, err := http.NewRequestWithContext(ctx, "POST", s.upstream, bytes.NewReader(body))
	if err == nil {
		req.Header.Set("Content-Type", "application/json")
		var res *http.Response
		res, err = s.http.Do(req)
		if err == nil {
			defer res.Body.Close()
			if res.StatusCode == 200 {
				if body, ok = limited(res.Body, maxScan); ok && ctx.Err() == nil {
					w.Header().Set("Content-Type", "application/json")
					w.Write(body)
					return
				}
			}
		}
	}
	if ctx.Err() == context.DeadlineExceeded {
		fail(scanDeadline)
		reply(w, 504, `{"reason":"scan_deadline"}`)
		return
	}
	fail(scanFailed)
	reply(w, 502, `{"reason":"scan_failed"}`)
}

func outbound() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DisableKeepAlives: true, DisableCompression: true, MaxResponseHeaderBytes: 8192,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func serve(address string, handler http.HandlerFunc, limit time.Duration, failed chan<- struct{}) (*http.Server, error) {
	listener, err := net.Listen("tcp4", address)
	if err != nil {
		return nil, err
	}
	server := &http.Server{
		Handler: handler, ReadTimeout: limit, WriteTimeout: limit,
		IdleTimeout: limit, MaxHeaderBytes: 4096, ErrorLog: log.New(io.Discard, "", 0),
	}
	go func() {
		if err := server.Serve(listener); err != http.ErrServerClosed {
			select {
			case failed <- struct{}{}:
			default:
			}
		}
	}()
	return server, nil
}

func waitFor(ctx context.Context, httpClient *http.Client, scheduler, executor *child, path string, check func([]byte) bool) bool {
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	var executorDone <-chan struct{}
	if executor != nil {
		executorDone = executor.done
	}
	for {
		select {
		case <-ctx.Done():
			return false
		case <-scheduler.done:
			return false
		case <-executorDone:
			return false
		case <-tick.C:
		}
		req, _ := http.NewRequestWithContext(ctx, "GET", "http://127.0.0.1:"+schedulerPort+path, nil)
		res, err := httpClient.Do(req)
		if err == nil {
			body, ok := limited(res.Body, 4096)
			res.Body.Close()
			if ok && res.StatusCode == 200 && check(body) {
				return true
			}
		}
	}
}

func registered(body []byte) bool {
	var executors []struct {
		ID            string
		Specification struct{ Vcores int }
	}
	return json.Unmarshal(body, &executors) == nil && len(executors) == 1 &&
		executors[0].ID == executorID && executors[0].Specification.Vcores == 1
}

func run(ctx context.Context) (string, string) {
	null, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		return "supervisor", "dev_null"
	}
	defer null.Close()
	procs := &children{live: make(map[int]*child), null: null, program: program}
	go procs.reap()
	lifetime, cancel := context.WithCancel(ctx)
	s := &service{procs: procs, ctx: lifetime, upstream: scanURL, http: outbound()}
	var selfCheck *child
	defer func() {
		cancel()
		s.mu.Lock()
		s.ready = false
		client := s.client
		s.mu.Unlock()
		procs.stop(client)
		procs.stop(s.executor)
		procs.stop(s.scheduler)
		procs.stop(selfCheck)
	}()
	failed := make(chan struct{}, 1)
	api, err := serve("0.0.0.0:8080", s.api, 2*time.Second, failed)
	if err != nil {
		return "supervisor", "api_bind"
	}
	defer api.Close()
	relay, err := serve("127.0.0.1:"+relayPort, s.scan, scanLimit+time.Second, failed)
	if err != nil {
		return "relay", "relay_bind"
	}
	defer relay.Close()

	startup, stopStartup := context.WithTimeout(lifetime, startupLimit)
	defer stopStartup()
	selfCheck, err = procs.start(null, "self-check")
	if err != nil {
		return "self-check", "start_failed"
	}
	select {
	case <-startup.Done():
		return "self-check", "startup_interrupted"
	case <-selfCheck.done:
		if selfCheck.exit != "ok" {
			return "self-check", "self_check_failed"
		}
	}
	s.scheduler, err = procs.start(null, "scheduler", schedulerPort)
	if err != nil {
		return "scheduler", "start_failed"
	}
	probe := outbound()
	probe.Timeout = 250 * time.Millisecond
	if !waitFor(startup, probe, s.scheduler, nil, "/api/version", json.Valid) {
		return "scheduler", "startup_failed"
	}
	work, err := os.MkdirTemp("/tmp", "ballista-")
	if err != nil {
		return "executor", "work_dir"
	}
	s.executor, err = procs.start(null, "executor", schedulerPort, executorID, flightPort, grpcPort,
		relayPort, work, "/opt/axon/bindings.json")
	if err != nil {
		return "executor", "start_failed"
	}
	if !waitFor(startup, probe, s.scheduler, s.executor, "/api/executors", registered) {
		return "executor", "registration_failed"
	}
	s.mu.Lock()
	s.ready = true
	event("ready", "supervisor", "ok")
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return "supervisor", "signal"
	case <-failed:
		return "supervisor", "listener_failed"
	case <-s.scheduler.done:
		return s.childLost("scheduler")
	case <-s.executor.done:
		return s.childLost("executor")
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	role, reason := run(ctx)
	if ctx.Err() != nil {
		event("exit", "supervisor", "signal")
		return
	}
	event("exit", role, reason)
	os.Exit(1)
}
