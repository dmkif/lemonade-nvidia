package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- fakes ----

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }
func newClock() *clock               { return &clock{t: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)} }

type fakeCtl struct {
	wakes, shutdowns atomic.Int32
	fail             atomic.Bool
}

func (f *fakeCtl) Wake(context.Context) error {
	f.wakes.Add(1)
	if f.fail.Load() {
		return fmt.Errorf("down")
	}
	return nil
}
func (f *fakeCtl) Shutdown(context.Context) error {
	f.shutdowns.Add(1)
	if f.fail.Load() {
		return fmt.Errorf("down")
	}
	return nil
}

type memStore struct {
	mu sync.Mutex
	s  Switches
}

func (m *memStore) Load(context.Context) (Switches, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.s, nil
}
func (m *memStore) Save(_ context.Context, s Switches) error {
	m.mu.Lock()
	m.s = s
	m.mu.Unlock()
	return nil
}

func testCfg() *Config {
	c := defaults()
	c.HoldWaitLimit.Duration = 2 * time.Second
	c.ModelsSeed = json.RawMessage(`{"object":"list","data":[{"id":"seed-model"}]}`)
	return c
}

func newWaker(t *testing.T) (*Waker, *fakeCtl, *clock) {
	t.Helper()
	c := newClock()
	ctl := &fakeCtl{}
	w := NewWaker(testCfg(), ctl, NewMetrics(), c.now)
	w.SetSwitches(Switches{})
	return w, ctl, c
}

var (
	obsOff   = Observation{}
	obsReady = Observation{Reachable: true, Ready: true, Busy: &Busy{}}
)

func state(w *Waker) string { s, _ := w.State(); return s }

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not reached")
}

// bring a waker into ready with uptime and idle time already used up
func readyAndIdle(t *testing.T) (*Waker, *fakeCtl, *clock) {
	w, ctl, c := newWaker(t)
	w.Observe(obsReady)
	if state(w) != stReady {
		t.Fatalf("state %s", state(w))
	}
	return w, ctl, c
}

// ---- state machine ----

func TestManualStartBecomesReadyAndShutsDownAfterIdleAndUptime(t *testing.T) {
	w, ctl, c := readyAndIdle(t)
	c.add(16 * time.Minute) // idle reached, uptime 16 < 20
	w.Observe(obsReady)
	if state(w) != stReady {
		t.Fatal("shut down before minimum uptime")
	}
	c.add(5 * time.Minute)
	w.Observe(obsReady)
	if state(w) != stShuttingDown {
		t.Fatalf("state %s", state(w))
	}
	waitFor(t, func() bool { return ctl.shutdowns.Load() == 1 })
	w.Observe(obsOff)
	w.Observe(obsOff)
	if state(w) != stOff {
		t.Fatalf("state %s", state(w))
	}
}

func TestDemandResetsIdle(t *testing.T) {
	w, _, c := readyAndIdle(t)
	c.add(19 * time.Minute)
	w.Demand(false)
	c.add(14 * time.Minute) // uptime 33, idle 14
	w.Observe(obsReady)
	if state(w) != stReady {
		t.Fatal("shut down although last demand 14 min ago")
	}
	c.add(2 * time.Minute)
	w.Observe(obsReady)
	if state(w) != stShuttingDown {
		t.Fatal("no shutdown after 16 min idle")
	}
}

func TestBusyGuardOrInflightPreventsShutdownAndRestartsIdle(t *testing.T) {
	w, _, c := readyAndIdle(t)
	c.add(25 * time.Minute)
	w.Observe(Observation{Reachable: true, Ready: true, Busy: &Busy{JobsRunning: 1}})
	if state(w) != stReady {
		t.Fatal("shut down during a music job")
	}
	c.add(10 * time.Minute) // job finished 10 min ago
	w.Observe(obsReady)
	if state(w) != stReady {
		t.Fatal("idle must count from the end of the job")
	}
	w.Begin()
	c.add(30 * time.Minute)
	w.Observe(obsReady)
	if state(w) != stReady {
		t.Fatal("shut down with a request in the proxy")
	}
	w.End()
	w.Observe(obsReady)
	if state(w) != stShuttingDown {
		t.Fatal("expected shutdown")
	}
}

func TestUnknownBusyOrSwitchesNeverShutDown(t *testing.T) {
	w, _, c := readyAndIdle(t)
	c.add(time.Hour)
	w.Observe(Observation{Reachable: true, Ready: true}) // old guard without busy
	if state(w) != stReady {
		t.Fatal("shut down without busy information")
	}
	w2 := NewWaker(testCfg(), &fakeCtl{}, NewMetrics(), c.now) // switches never read
	w2.Observe(obsReady)
	c.add(time.Hour)
	w2.Observe(obsReady)
	if state(w2) != stReady {
		t.Fatal("shut down before switches were known")
	}
}

func TestHoldAndLockPreventShutdown(t *testing.T) {
	w, _, c := readyAndIdle(t)
	w.SetSwitches(Switches{Hold: true})
	c.add(time.Hour)
	w.Observe(obsReady)
	if state(w) != stReady {
		t.Fatal("hold ignored")
	}
	w.SetSwitches(Switches{Lock: true})
	w.Observe(obsReady)
	if state(w) != stReady {
		t.Fatal("lock ignored")
	}
}

func TestWakeOnDemandAndReady(t *testing.T) {
	w, ctl, _ := newWaker(t)
	w.Demand(true)
	if state(w) != stWaking {
		t.Fatalf("state %s", state(w))
	}
	waitFor(t, func() bool { return ctl.wakes.Load() == 1 })
	w.Demand(true)
	w.Observe(obsOff)
	if ctl.wakes.Load() != 1 || state(w) != stWaking {
		t.Fatal("second wake while waking")
	}
	w.Observe(obsReady)
	if state(w) != stReady {
		t.Fatal("not ready")
	}
}

func TestLockPreventsWake(t *testing.T) {
	w, ctl, _ := newWaker(t)
	w.SetSwitches(Switches{Lock: true})
	w.Demand(true)
	if state(w) != stOff || ctl.wakes.Load() != 0 {
		t.Fatal("woke although locked")
	}
}

func TestFastRespectsMinRestHoldDoesNot(t *testing.T) {
	w, ctl, c := readyAndIdle(t)
	c.add(time.Hour)
	w.Observe(obsReady) // -> shutting_down
	w.Observe(obsOff)
	w.Observe(obsOff) // -> off
	w.Demand(false)
	if state(w) != stOff {
		t.Fatal("fast woke within minimum rest")
	}
	w.Demand(true)
	if state(w) != stWaking {
		t.Fatal("hold must wake within minimum rest")
	}
	_ = ctl
}

func TestWakeDeadlineFaultsAndLimit(t *testing.T) {
	w, ctl, c := newWaker(t)
	for i := 0; i < 3; i++ {
		w.Demand(true)
		c.add(301 * time.Second)
		w.Observe(obsOff)
		if state(w) != stFaulted {
			t.Fatalf("attempt %d: state %s", i, state(w))
		}
		c.add(30 * time.Minute)
		w.Observe(obsOff)        // faulted expires -> off
		c.add(-29 * time.Minute) // keep the attempts inside one 30 min window
	}
	waitFor(t, func() bool { return ctl.wakes.Load() == 3 })
	w.Demand(true)
	if state(w) != stFaulted || ctl.wakes.Load() != 3 {
		t.Fatalf("limit not enforced: %s, %d wakes", state(w), ctl.wakes.Load())
	}
	if err := w.OperatorWake(); err != nil || state(w) != stWaking {
		t.Fatal("operator wake must bypass the limit")
	}
}

func TestWebhookErrorFaults(t *testing.T) {
	w, ctl, _ := newWaker(t)
	ctl.fail.Store(true)
	w.Demand(true)
	waitFor(t, func() bool { return state(w) == stFaulted })
}

func TestShutdownDeadlineFaultsWithoutSecondCommand(t *testing.T) {
	w, ctl, c := readyAndIdle(t)
	c.add(time.Hour)
	w.Observe(obsReady)
	waitFor(t, func() bool { return ctl.shutdowns.Load() == 1 })
	c.add(601 * time.Second)
	w.Observe(obsReady)
	if state(w) != stFaulted {
		t.Fatalf("state %s", state(w))
	}
	c.add(time.Minute)
	w.Observe(obsReady) // host still there: back to ready, but no new shutdown right away
	if ctl.shutdowns.Load() != 1 {
		t.Fatal("second shutdown command")
	}
}

func TestDemandDuringShutdownWakesAgain(t *testing.T) {
	w, ctl, c := readyAndIdle(t)
	c.add(time.Hour)
	w.Observe(obsReady)
	w.Demand(true)
	if state(w) != stShuttingDown {
		t.Fatal("must finish shutting down")
	}
	w.Observe(obsOff)
	w.Observe(obsOff)
	if state(w) != stWaking {
		t.Fatalf("state %s, want waking", state(w))
	}
	waitFor(t, func() bool { return ctl.wakes.Load() == 1 })
}

func TestGuardLostWhileReadyMeansOff(t *testing.T) {
	w, _, _ := readyAndIdle(t)
	w.Observe(obsOff)
	w.Observe(obsOff)
	if state(w) != stReady {
		t.Fatal("two misses must not count as off")
	}
	w.Observe(obsOff)
	if state(w) != stOff {
		t.Fatal("expected off")
	}
}

// ---- proxy ----

type proxyEnv struct {
	w     *Waker
	ctl   *fakeCtl
	clk   *clock
	px    *httptest.Server
	hits  atomic.Int32
	auths chan string
}

func newProxyEnv(t *testing.T) *proxyEnv {
	t.Helper()
	e := &proxyEnv{auths: make(chan string, 100)}
	guard := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		e.hits.Add(1)
		e.auths <- r.Header.Get("Authorization")
		if r.URL.Path == "/v1/models" {
			io.WriteString(rw, `{"object":"list","data":[{"id":"live-model"}]}`)
			return
		}
		io.WriteString(rw, "upstream "+r.Method+" "+r.URL.Path)
	}))
	cfg := testCfg()
	cfg.GuardURL = guard.URL
	e.w, e.ctl, e.clk = newWaker(t)
	e.w.cfg = cfg
	px, err := NewProxy(cfg, e.w, e.w.m)
	if err != nil {
		t.Fatal(err)
	}
	e.px = httptest.NewServer(px)
	t.Cleanup(func() { e.px.Close(); guard.Close() })
	return e
}

func (e *proxyEnv) do(method, path string) (int, string, http.Header) {
	req, _ := http.NewRequest(method, e.px.URL+path, strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Authorization", "Bearer client-key")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		panic(err)
	}
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

func TestHoldWaitsWakesOnceAndForwards(t *testing.T) {
	e := newProxyEnv(t)
	var wg sync.WaitGroup
	codes := make(chan int, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, _, _ := e.do("POST", "/hold/v1/chat/completions")
			codes <- c
		}()
	}
	waitFor(t, func() bool { return e.ctl.wakes.Load() == 1 })
	time.Sleep(50 * time.Millisecond)
	if e.hits.Load() != 0 {
		t.Fatal("forwarded before ready")
	}
	e.w.Observe(obsReady)
	wg.Wait()
	close(codes)
	for c := range codes {
		if c != 200 {
			t.Fatalf("code %d", c)
		}
	}
	if e.ctl.wakes.Load() != 1 {
		t.Fatalf("%d wakes", e.ctl.wakes.Load())
	}
	if a := <-e.auths; a != "Bearer client-key" {
		t.Fatalf("authorization not passed through: %q", a)
	}
}

func TestHoldTimeout(t *testing.T) {
	e := newProxyEnv(t)
	c, body, _ := e.do("POST", "/hold/v1/chat/completions")
	if c != 503 || !strings.Contains(body, "wake_timeout") || e.hits.Load() != 0 {
		t.Fatalf("%d %s", c, body)
	}
}

func TestFastRejectsImmediatelyAndWakes(t *testing.T) {
	e := newProxyEnv(t)
	start := time.Now()
	c, body, h := e.do("POST", "/fast/v1/chat/completions")
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("fast path waited")
	}
	if c != 503 || !strings.Contains(body, "host_off") || h.Get("Retry-After") != "120" {
		t.Fatalf("%d %s %v", c, body, h)
	}
	waitFor(t, func() bool { return e.ctl.wakes.Load() == 1 })
	e.w.Observe(obsReady)
	if c, body, _ := e.do("POST", "/fast/v1/chat/completions"); c != 200 || body != "upstream POST /v1/chat/completions" {
		t.Fatalf("%d %s", c, body)
	}
}

func TestModelsNeverWake(t *testing.T) {
	e := newProxyEnv(t)
	c, body, _ := e.do("GET", "/hold/v1/models")
	if c != 200 || !strings.Contains(body, "seed-model") {
		t.Fatalf("%d %s", c, body)
	}
	if c, body, _ := e.do("GET", "/fast/v1/models/seed-model"); c != 200 || !strings.Contains(body, "seed-model") {
		t.Fatalf("%d %s", c, body)
	}
	if c, _, _ := e.do("GET", "/v1/health"); c != 404 {
		t.Fatal("unprefixed path must be 404")
	}
	if c, _, _ := e.do("GET", "/hold/v1/health"); c != 503 {
		t.Fatal("other paths must not wake and must fail while off")
	}
	time.Sleep(20 * time.Millisecond)
	if e.ctl.wakes.Load() != 0 || state(e.w) != stOff {
		t.Fatal("probe woke the host")
	}
	// ready: live list is served and cached for later
	e.w.Observe(obsReady)
	e.clk.add(10 * time.Minute)
	if _, body, _ := e.do("GET", "/hold/v1/models"); !strings.Contains(body, "live-model") {
		t.Fatal(body)
	}
	e.clk.add(6 * time.Minute)
	e.clk.add(5 * time.Minute)
	e.w.Observe(obsReady)
	if state(e.w) != stShuttingDown {
		t.Fatal("models probe must not reset the idle timer")
	}
	e.w.Observe(obsOff)
	e.w.Observe(obsOff)
	if _, body, _ := e.do("GET", "/hold/v1/models"); !strings.Contains(body, "live-model") {
		t.Fatal("cached list not used")
	}
}

func TestLockedRejects(t *testing.T) {
	e := newProxyEnv(t)
	e.w.SetSwitches(Switches{Lock: true})
	if c, body, _ := e.do("POST", "/hold/v1/chat/completions"); c != 503 || !strings.Contains(body, "locked") {
		t.Fatalf("%d %s", c, body)
	}
}

// ---- admin ----

func TestAdminSwitchesPersist(t *testing.T) {
	w, _, c := newWaker(t)
	st := &memStore{}
	srv := httptest.NewServer(&Admin{w: w, st: st, now: c.now})
	defer srv.Close()
	resp, _ := http.Post(srv.URL+"/lock?on=true&by=test", "", nil)
	if resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	if s, _ := st.Load(context.Background()); !s.Lock || s.LockBy != "test" {
		t.Fatalf("%+v", s)
	}
	if !w.Switches().Lock {
		t.Fatal("waker not updated")
	}
	resp, _ = http.Post(srv.URL+"/wake", "", nil)
	if resp.StatusCode != 409 {
		t.Fatal("wake while locked must fail")
	}
	resp, _ = http.Get(srv.URL + "/status")
	var s Status
	json.NewDecoder(resp.Body).Decode(&s)
	if !s.Lock || s.State != stOff {
		t.Fatalf("%+v", s)
	}
}

func TestMetricsContainNoSecrets(t *testing.T) {
	m := NewMetrics()
	var b strings.Builder
	m.Write(&b)
	for _, want := range []string{`wake_state{state="off"}`, `wake_wakeups_total{result="webhook_error"} 0`, `wake_requests_total{path="hold",result="proxied"} 0`} {
		if !strings.Contains(b.String(), want) {
			t.Fatalf("missing %s", want)
		}
	}
}
