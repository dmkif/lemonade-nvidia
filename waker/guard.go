package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

// probeGuard reads /guard/status. Ready requires state "ready" and a completed model sync.
func probeGuard(ctx context.Context, c *http.Client, base string) Observation {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", base+"/guard/status", nil)
	resp, err := c.Do(req)
	if err != nil {
		return Observation{}
	}
	defer resp.Body.Close()
	var st struct {
		State string `json:"state"`
		Sync  *struct {
			Complete bool `json:"complete"`
		} `json:"sync"`
		Busy *Busy `json:"busy"`
	}
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&st) != nil {
		return Observation{Reachable: true}
	}
	return Observation{Reachable: true, Ready: st.State == "ready" && (st.Sync == nil || st.Sync.Complete), Busy: st.Busy}
}

// observe probes the guard every interval and whenever the waker asks for it.
func observe(ctx context.Context, w *Waker, c *http.Client, base string, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		w.Observe(probeGuard(ctx, c, base))
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-w.kick:
			// waking: look again soon, the host needs ~100 s
		}
	}
}
