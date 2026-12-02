package main

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"
)

// Host states (specs/010-on-demand-gpu-power/data-model.md).
const (
	stOff          = "off"
	stWaking       = "waking"
	stReady        = "ready"
	stShuttingDown = "shutting_down"
	stFaulted      = "faulted"
)

var allStates = []string{stOff, stWaking, stReady, stShuttingDown, stFaulted}

var (
	errLocked      = errors.New("locked")
	errWakeFailed  = errors.New("wake_failed")
	errWakeTimeout = errors.New("wake_timeout")
)

// Controller asks Home Assistant to wake or shut down the host. Both calls only report whether
// the request was accepted; the effect is seen through the guard.
type Controller interface {
	Wake(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

// Busy is the guard's view of running work (guard /guard/status "busy").
type Busy struct {
	InFlight    int `json:"in_flight"`
	Waiting     int `json:"waiting"`
	JobsQueued  int `json:"jobs_queued"`
	JobsRunning int `json:"jobs_running"`
}

func (b Busy) zero() bool { return b == Busy{} }

// Observation is one look at the guard.
type Observation struct {
	Reachable bool
	Ready     bool  // state ready and model sync complete
	Busy      *Busy // nil if the guard does not report it (older image): never shut down then
}

// Switches are the operator switches (ConfigMap lemonade-wake-state).
type Switches struct {
	Hold, Lock           bool
	HoldSince, LockSince string
	HoldBy, LockBy       string
	Known                bool // false until read once: treated as hold (no automatic shutdown)
}

type Waker struct {
	cfg  *Config
	ctl  Controller
	m    *Metrics
	now  func() time.Time
	kick chan struct{} // asks the observer for an immediate probe

	mu           sync.Mutex
	state        string
	since        time.Time
	readySince   time.Time
	offSince     time.Time
	lastDemand   time.Time
	lastTrigger  string
	lastWake     time.Time
	lastShutdown time.Time
	wakeCalls    []time.Time
	pendingWake  bool
	guardFails   int
	busy         *Busy
	inflight     int
	sw           Switches
	changed      chan struct{}
}

func NewWaker(cfg *Config, ctl Controller, m *Metrics, now func() time.Time) *Waker {
	t := now()
	w := &Waker{cfg: cfg, ctl: ctl, m: m, now: now, kick: make(chan struct{}, 1),
		state: stOff, since: t, offSince: t.Add(-cfg.MinRest.Duration), lastDemand: t, changed: make(chan struct{})}
	m.setState(stOff)
	return w
}

// setState must be called with mu held.
func (w *Waker) setState(s string) {
	if s == w.state {
		return
	}
	log.Printf("state %s -> %s", w.state, s)
	w.state, w.since = s, w.now()
	switch s {
	case stReady:
		w.readySince = w.since
	case stOff:
		w.offSince = w.since
	}
	w.m.setState(s)
	close(w.changed)
	w.changed = make(chan struct{})
}

func (w *Waker) probeNow() {
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

// Begin/End count requests passing through the proxy (no shutdown while > 0).
func (w *Waker) Begin() { w.mu.Lock(); w.inflight++; w.mu.Unlock() }
func (w *Waker) End()   { w.mu.Lock(); w.inflight--; w.mu.Unlock() }

// Demand records an inference request at the pve002 step and wakes the host if needed.
// hold=true for the "local only" path (ignores the minimum rest time).
func (w *Waker) Demand(hold bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lastDemand = w.now()
	if w.sw.Lock {
		return
	}
	trigger := "fast"
	if hold {
		trigger = "hold"
	}
	switch w.state {
	case stOff:
		if !hold && w.now().Sub(w.offSince) < w.cfg.MinRest.Duration {
			return
		}
		w.wakeLocked(trigger, false)
	case stShuttingDown:
		w.pendingWake = true
	}
}

// wakeLocked sends the wake call unless the attempt limit is reached. mu held.
func (w *Waker) wakeLocked(trigger string, operator bool) {
	now := w.now()
	var recent []time.Time
	for _, t := range w.wakeCalls {
		if now.Sub(t) < w.cfg.WakeWindow.Duration {
			recent = append(recent, t)
		}
	}
	if operator {
		recent = nil
	}
	if len(recent) >= w.cfg.WakeLimit {
		w.wakeCalls = recent
		log.Printf("wake limit reached (%d in %s)", len(recent), w.cfg.WakeWindow.Duration)
		w.m.wakeup("limit")
		w.setState(stFaulted)
		return
	}
	w.wakeCalls = append(recent, now)
	w.lastTrigger, w.lastWake, w.pendingWake = trigger, now, false
	w.setState(stWaking)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := w.ctl.Wake(ctx); err != nil {
			log.Printf("wake webhook failed: %v", err)
			w.m.wakeup("webhook_error")
			w.mu.Lock()
			if w.state == stWaking {
				w.setState(stFaulted)
			}
			w.mu.Unlock()
			return
		}
		w.m.wakeup("sent")
		w.probeNow()
	}()
	w.probeNow()
}

// Observe applies one guard observation and runs the deadline and idle checks.
func (w *Waker) Observe(o Observation) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	w.m.setGuardUp(o.Reachable)
	if o.Reachable {
		w.guardFails = 0
		w.busy = o.Busy
	} else {
		w.guardFails++
		w.busy = nil
	}
	switch w.state {
	case stOff, stFaulted:
		if o.Ready {
			if w.state == stOff {
				w.lastTrigger = "manual-start"
			}
			w.setState(stReady)
		} else if o.Reachable && w.state == stOff {
			w.lastTrigger = "manual-start"
			w.setState(stWaking) // host started by hand, guard still loading
		} else if w.state == stFaulted && now.Sub(w.since) >= w.cfg.FaultedFor.Duration {
			w.setState(stOff)
		}
	case stWaking:
		if o.Ready {
			w.setState(stReady)
		} else if now.Sub(w.since) > w.cfg.WakeDeadline.Duration {
			log.Printf("host not ready %s after wake", w.cfg.WakeDeadline.Duration)
			w.m.wakeup("deadline")
			w.setState(stFaulted)
		}
	case stReady:
		if !o.Reachable && w.guardFails >= 3 {
			w.setState(stOff) // crashed or switched off by hand
			return
		}
		if o.Reachable && !o.Ready {
			return // guard (re)starting: no shutdown decision now
		}
		w.idleCheckLocked(now)
	case stShuttingDown:
		if !o.Reachable && w.guardFails >= 2 {
			w.m.shutdown("done")
			w.setState(stOff)
			if w.pendingWake && !w.sw.Lock {
				w.wakeLocked(w.lastTrigger, false)
			}
		} else if now.Sub(w.since) > w.cfg.ShutdownDeadline.Duration {
			log.Printf("host still up %s after shutdown", w.cfg.ShutdownDeadline.Duration)
			w.m.shutdown("deadline")
			w.setState(stFaulted)
		}
	}
}

// IdleRemaining is the time until the idle limit, 0 if reached. mu held.
func (w *Waker) idleRemainingLocked(now time.Time) time.Duration {
	r := w.cfg.IdleTimeout.Duration - now.Sub(w.lastDemand)
	if r < 0 {
		return 0
	}
	return r
}

func (w *Waker) idleCheckLocked(now time.Time) {
	w.m.setIdleRemaining(w.idleRemainingLocked(now))
	if w.sw.Hold || w.sw.Lock || !w.sw.Known {
		return
	}
	if w.inflight > 0 || w.busy == nil || !w.busy.zero() {
		if w.busy != nil && !w.busy.zero() {
			w.lastDemand = now // idle time starts after the last job (US3.2)
		}
		return
	}
	if w.idleRemainingLocked(now) > 0 || now.Sub(w.readySince) < w.cfg.MinUptime.Duration {
		return
	}
	w.shutdownLocked()
}

func (w *Waker) shutdownLocked() {
	w.lastShutdown, w.pendingWake = w.now(), false
	w.setState(stShuttingDown)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := w.ctl.Shutdown(ctx); err != nil {
			log.Printf("shutdown webhook failed: %v", err)
			w.m.shutdown("webhook_error")
			w.mu.Lock()
			if w.state == stShuttingDown {
				w.lastDemand = w.now() // try again after another idle period, not in a loop
				w.setState(stReady)
				w.readySince = w.readySince.Add(-w.cfg.MinUptime.Duration)
			}
			w.mu.Unlock()
			return
		}
		w.m.shutdown("sent")
	}()
}

// WaitReady blocks until the host is ready, the limit expires or waking failed.
func (w *Waker) WaitReady(ctx context.Context, limit time.Duration) error {
	deadline := time.NewTimer(limit)
	defer deadline.Stop()
	for {
		w.mu.Lock()
		st, locked, ch := w.state, w.sw.Lock, w.changed
		w.mu.Unlock()
		switch {
		case st == stReady:
			return nil
		case locked:
			return errLocked
		case st == stFaulted:
			return errWakeFailed
		}
		select {
		case <-ch:
		case <-deadline.C:
			return errWakeTimeout
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// State returns the current state and lock switch.
func (w *Waker) State() (string, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.state, w.sw.Lock
}

// SetSwitches applies the operator switches read from the ConfigMap.
func (w *Waker) SetSwitches(s Switches) {
	w.mu.Lock()
	defer w.mu.Unlock()
	s.Known = true
	w.sw = s
	w.m.setSwitch("hold", s.Hold)
	w.m.setSwitch("lock", s.Lock)
}

func (w *Waker) Switches() Switches { w.mu.Lock(); defer w.mu.Unlock(); return w.sw }

// OperatorWake wakes from off or faulted regardless of the attempt limit (not when locked).
func (w *Waker) OperatorWake() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sw.Lock {
		return errLocked
	}
	if w.state == stOff || w.state == stFaulted {
		w.wakeLocked("operator", true)
	}
	return nil
}

var errBusy = errors.New("busy")

// OperatorShutdown shuts down a ready host if nothing is running (ignores idle time and hold).
func (w *Waker) OperatorShutdown() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sw.Lock {
		return errLocked
	}
	if w.state != stReady {
		return errors.New("not ready")
	}
	if w.inflight > 0 || w.busy == nil || !w.busy.zero() {
		return errBusy
	}
	w.lastTrigger = "operator"
	w.shutdownLocked()
	return nil
}

// Status is the admin /status document (no keys, no request content).
type Status struct {
	State          string `json:"state"`
	Since          string `json:"since"`
	IdleRemainingS int    `json:"idle_remaining_s"`
	UptimeS        int    `json:"uptime_s"`
	LastTrigger    string `json:"last_trigger"`
	LastWake       string `json:"last_wake"`
	LastShutdown   string `json:"last_shutdown"`
	Hold           bool   `json:"hold"`
	Lock           bool   `json:"lock"`
	SwitchesKnown  bool   `json:"switches_known"`
	GuardBusy      *Busy  `json:"guard_busy"`
	ProxyInflight  int    `json:"proxy_inflight"`
	WakeCalls30m   int    `json:"wake_calls_30m"`
}

func ts(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format(time.RFC3339)
}

func (w *Waker) Status() Status {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	s := Status{State: w.state, Since: ts(w.since), LastTrigger: w.lastTrigger, LastWake: ts(w.lastWake),
		LastShutdown: ts(w.lastShutdown), Hold: w.sw.Hold, Lock: w.sw.Lock, SwitchesKnown: w.sw.Known,
		GuardBusy: w.busy, ProxyInflight: w.inflight}
	if w.state == stReady {
		s.IdleRemainingS = int(w.idleRemainingLocked(now).Seconds())
		s.UptimeS = int(now.Sub(w.readySince).Seconds())
	}
	for _, t := range w.wakeCalls {
		if now.Sub(t) < w.cfg.WakeWindow.Duration {
			s.WakeCalls30m++
		}
	}
	return s
}
