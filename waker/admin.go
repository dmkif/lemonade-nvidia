package main

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// Admin is the operator interface (port 9091, not in the Service; reached via kubectl port-forward).
type Admin struct {
	w   *Waker
	st  SwitchStore
	now func() time.Time
	mu  sync.Mutex // serialises switch changes
}

func writeJSON(rw http.ResponseWriter, code int, v any) {
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(code)
	json.NewEncoder(rw).Encode(v)
}

func (a *Admin) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == "GET" && r.URL.Path == "/status":
		writeJSON(rw, 200, a.w.Status())
	case r.Method == "POST" && (r.URL.Path == "/hold" || r.URL.Path == "/lock"):
		on := r.URL.Query().Get("on")
		if on != "true" && on != "false" {
			writeJSON(rw, 400, map[string]string{"error": "on=true|false"})
			return
		}
		by := r.URL.Query().Get("by")
		if by == "" {
			by = "admin"
		}
		if len(by) > 40 {
			by = by[:40]
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		s, err := a.st.Load(r.Context())
		if err != nil {
			writeJSON(rw, 503, map[string]string{"error": "switch store: " + err.Error()})
			return
		}
		now := a.now().Format(time.RFC3339)
		if r.URL.Path == "/hold" {
			s.Hold, s.HoldSince, s.HoldBy = on == "true", now, by
		} else {
			s.Lock, s.LockSince, s.LockBy = on == "true", now, by
		}
		if err := a.st.Save(r.Context(), s); err != nil {
			writeJSON(rw, 503, map[string]string{"error": "switch store: " + err.Error()})
			return
		}
		a.w.SetSwitches(s)
		writeJSON(rw, 200, a.w.Status())
	case r.Method == "POST" && r.URL.Path == "/wake":
		if err := a.w.OperatorWake(); err != nil {
			writeJSON(rw, 409, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(rw, 200, a.w.Status())
	case r.Method == "POST" && r.URL.Path == "/shutdown":
		if err := a.w.OperatorShutdown(); err != nil {
			writeJSON(rw, 409, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(rw, 200, a.w.Status())
	default:
		writeJSON(rw, 404, map[string]string{"error": "not found"})
	}
}
