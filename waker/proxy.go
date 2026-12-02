package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Proxy serves /hold/... and /fast/... in front of the guard (contracts/wake-proxy-api.md).
// It never reads or logs request bodies and passes the Authorization header through unchanged;
// the guard enforces the allowlist and the key.
type Proxy struct {
	cfg *Config
	w   *Waker
	m   *Metrics
	rp  *httputil.ReverseProxy

	modelsMu sync.Mutex
	models   []byte
}

func NewProxy(cfg *Config, w *Waker, m *Metrics) (*Proxy, error) {
	target, err := url.Parse(cfg.GuardURL)
	if err != nil {
		return nil, err
	}
	p := &Proxy{cfg: cfg, w: w, m: m, models: cfg.ModelsSeed}
	p.rp = &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.Out.Host = target.Host
		},
		FlushInterval:  -1, // stream (SSE) without buffering
		ModifyResponse: p.cacheModels,
		ErrorHandler: func(rw http.ResponseWriter, r *http.Request, err error) {
			errJSON(rw, http.StatusBadGateway, "guard_unreachable", 0)
		},
	}
	return p, nil
}

// isDemand: only requests that make a model answer count (FR-015).
func isDemand(method, path string) bool {
	switch {
	case method == "POST":
		switch path {
		case "/v1/chat/completions", "/v1/completions", "/v1/embeddings", "/v1/audio/generations",
			"/v1/images/generations", "/guard/jobs/audio":
			return true
		}
	case method == "GET":
		return strings.HasPrefix(path, "/guard/jobs/")
	}
	return false
}

func isModels(method, path string) bool {
	return method == "GET" && (path == "/v1/models" || strings.HasPrefix(path, "/v1/models/"))
}

func errJSON(w http.ResponseWriter, code int, typ string, retryAfter time.Duration) {
	if retryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(int(retryAfter.Seconds())))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"type": typ, "message": "gpu host: " + typ}})
}

func (p *Proxy) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	var mode string
	switch {
	case strings.HasPrefix(r.URL.Path, "/hold/"):
		mode = "hold"
	case strings.HasPrefix(r.URL.Path, "/fast/"):
		mode = "fast"
	default:
		errJSON(rw, http.StatusNotFound, "not_found", 0)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/"+mode)
	r.URL.Path, r.URL.RawPath = path, ""

	if isModels(r.Method, path) {
		if st, _ := p.w.State(); st != stReady {
			p.serveModelsCache(rw, path, mode)
			return
		}
		p.forward(rw, r, mode)
		return
	}
	if !isDemand(r.Method, path) {
		if st, _ := p.w.State(); st != stReady {
			p.m.request(mode, "host_off")
			errJSON(rw, http.StatusServiceUnavailable, "host_off", p.cfg.FastRetryAfter.Duration)
			return
		}
		p.forward(rw, r, mode)
		return
	}

	p.w.Begin()
	defer p.w.End()
	p.w.Demand(mode == "hold")
	st, locked := p.w.State()
	if st != stReady {
		if locked {
			p.m.request(mode, "locked")
			errJSON(rw, http.StatusServiceUnavailable, "locked", 0)
			return
		}
		if mode == "fast" {
			p.m.request(mode, "host_off")
			errJSON(rw, http.StatusServiceUnavailable, "host_off", p.cfg.FastRetryAfter.Duration)
			return
		}
		start := time.Now()
		err := p.w.WaitReady(r.Context(), p.cfg.HoldWaitLimit.Duration)
		p.m.observeHold(time.Since(start))
		switch err {
		case nil:
		case errLocked:
			p.m.request(mode, "locked")
			errJSON(rw, http.StatusServiceUnavailable, "locked", 0)
			return
		case errWakeFailed:
			p.m.request(mode, "wake_failed")
			errJSON(rw, http.StatusServiceUnavailable, "wake_failed", 0)
			return
		default: // timeout or client gone
			p.m.request(mode, "wake_timeout")
			errJSON(rw, http.StatusServiceUnavailable, "wake_timeout", 0)
			return
		}
		p.w.Demand(true) // idle time counts from when the request really runs
	}
	p.forward(rw, r, mode)
}

func (p *Proxy) forward(rw http.ResponseWriter, r *http.Request, mode string) {
	p.m.request(mode, "proxied")
	p.rp.ServeHTTP(rw, r)
}

// cacheModels keeps the last /v1/models list so gateway probes are answered while the host is off.
func (p *Proxy) cacheModels(resp *http.Response) error {
	if resp.Request.Method != "GET" || resp.Request.URL.Path != "/v1/models" || resp.StatusCode != 200 {
		return nil
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	if err != nil {
		return err
	}
	if json.Valid(b) {
		p.modelsMu.Lock()
		p.models = b
		p.modelsMu.Unlock()
	}
	resp.Body = io.NopCloser(bytes.NewReader(b))
	resp.ContentLength = int64(len(b))
	resp.Header.Set("Content-Length", strconv.Itoa(len(b)))
	return nil
}

func (p *Proxy) serveModelsCache(rw http.ResponseWriter, path, mode string) {
	p.modelsMu.Lock()
	b := p.models
	p.modelsMu.Unlock()
	p.m.request(mode, "models_cache")
	rw.Header().Set("Content-Type", "application/json")
	if path == "/v1/models" {
		rw.Write(b)
		return
	}
	id, _ := url.PathUnescape(strings.TrimPrefix(path, "/v1/models/"))
	var list struct {
		Data []json.RawMessage `json:"data"`
	}
	json.Unmarshal(b, &list)
	for _, d := range list.Data {
		var e struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(d, &e) == nil && e.ID == id {
			rw.Write(d)
			return
		}
	}
	errJSON(rw, http.StatusNotFound, "model_not_found", 0)
}
