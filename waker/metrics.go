package main

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"time"
)

var holdBuckets = []float64{1, 5, 30, 60, 90, 120, 150, 180, 240, 300}

// Metrics in Prometheus text format. Counters start at 0 so alert rules see the first event.
type Metrics struct {
	mu        sync.Mutex
	state     string
	requests  map[string]int // "path|result"
	wakeups   map[string]int
	shutdowns map[string]int
	holdCount int
	holdSum   float64
	holdBkt   []int
	idleRem   float64
	switches  map[string]bool
	guardUp   bool
}

func NewMetrics() *Metrics {
	m := &Metrics{requests: map[string]int{},
		wakeups:   map[string]int{"sent": 0, "webhook_error": 0, "deadline": 0, "limit": 0},
		shutdowns: map[string]int{"sent": 0, "webhook_error": 0, "deadline": 0, "done": 0},
		holdBkt:   make([]int, len(holdBuckets)), switches: map[string]bool{"hold": false, "lock": false}}
	for _, p := range []string{"hold", "fast"} {
		for _, r := range []string{"proxied", "host_off", "wake_timeout", "locked", "wake_failed", "models_cache"} {
			m.requests[p+"|"+r] = 0
		}
	}
	return m
}

func (m *Metrics) setState(s string) { m.mu.Lock(); m.state = s; m.mu.Unlock() }
func (m *Metrics) request(path, result string) {
	m.mu.Lock()
	m.requests[path+"|"+result]++
	m.mu.Unlock()
}
func (m *Metrics) wakeup(r string)             { m.mu.Lock(); m.wakeups[r]++; m.mu.Unlock() }
func (m *Metrics) shutdown(r string)           { m.mu.Lock(); m.shutdowns[r]++; m.mu.Unlock() }
func (m *Metrics) setSwitch(n string, on bool) { m.mu.Lock(); m.switches[n] = on; m.mu.Unlock() }
func (m *Metrics) setGuardUp(up bool)          { m.mu.Lock(); m.guardUp = up; m.mu.Unlock() }
func (m *Metrics) setIdleRemaining(d time.Duration) {
	m.mu.Lock()
	m.idleRem = d.Seconds()
	m.mu.Unlock()
}
func (m *Metrics) observeHold(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := d.Seconds()
	m.holdCount++
	m.holdSum += s
	for i, b := range holdBuckets {
		if s <= b {
			m.holdBkt[i]++
		}
	}
}

func keys[V any](m map[string]V) []string {
	k := make([]string, 0, len(m))
	for x := range m {
		k = append(k, x)
	}
	sort.Strings(k)
	return k
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (m *Metrics) Write(w io.Writer) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range allStates {
		fmt.Fprintf(w, "wake_state{state=%q} %d\n", s, b2i(s == m.state))
	}
	for _, k := range keys(m.requests) {
		var p, r string
		for i := range k {
			if k[i] == '|' {
				p, r = k[:i], k[i+1:]
			}
		}
		fmt.Fprintf(w, "wake_requests_total{path=%q,result=%q} %d\n", p, r, m.requests[k])
	}
	for _, k := range keys(m.wakeups) {
		fmt.Fprintf(w, "wake_wakeups_total{result=%q} %d\n", k, m.wakeups[k])
	}
	for _, k := range keys(m.shutdowns) {
		fmt.Fprintf(w, "wake_shutdowns_total{result=%q} %d\n", k, m.shutdowns[k])
	}
	for i, b := range holdBuckets {
		fmt.Fprintf(w, "wake_hold_wait_seconds_bucket{le=\"%g\"} %d\n", b, m.holdBkt[i])
	}
	fmt.Fprintf(w, "wake_hold_wait_seconds_bucket{le=\"+Inf\"} %d\nwake_hold_wait_seconds_sum %g\nwake_hold_wait_seconds_count %d\n",
		m.holdCount, m.holdSum, m.holdCount)
	fmt.Fprintf(w, "wake_idle_remaining_seconds %g\n", m.idleRem)
	for _, k := range keys(m.switches) {
		fmt.Fprintf(w, "wake_switch{name=%q} %d\n", k, b2i(m.switches[k]))
	}
	fmt.Fprintf(w, "wake_guard_up %d\n", b2i(m.guardUp))
}
