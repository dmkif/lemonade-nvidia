// lemonade-wake: wake proxy in front of the Lemonade guard on the on-demand GPU host pve002.
// Spec: specs/010-on-demand-gpu-power in dmkif/k3s-gitops.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func logf(f string, a ...any) { log.Printf(f, a...) }

func main() {
	cfgPath := flag.String("config", "/etc/waker/config.json", "config file")
	flag.Parse()
	cfg, err := LoadConfig(*cfgPath)
	if err != nil {
		log.Fatal(err)
	}
	m := NewMetrics()
	ctl := &HAController{base: cfg.WebhookBase, wakeID: cfg.WakeID, shutdownID: cfg.ShutdownID,
		c: &http.Client{Timeout: 10 * time.Second}}
	w := NewWaker(cfg, ctl, m, time.Now)
	px, err := NewProxy(cfg, w, m)
	if err != nil {
		log.Fatal(err)
	}
	store, err := NewKubeStore(cfg.StateConfigMap)
	if err != nil {
		log.Fatalf("switch store: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	go syncSwitches(ctx, w, store, cfg.SwitchInterval.Duration)
	go observe(ctx, w, &http.Client{}, cfg.GuardURL, cfg.ProbeInterval.Duration)

	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "text/plain; version=0.0.4")
		m.Write(rw)
	})
	mux.HandleFunc("/healthz", func(rw http.ResponseWriter, r *http.Request) { rw.Write([]byte("ok")) })

	servers := []*http.Server{
		{Addr: cfg.Listen, Handler: px, ReadHeaderTimeout: 10 * time.Second},
		{Addr: cfg.MetricsListen, Handler: mux, ReadHeaderTimeout: 10 * time.Second},
		{Addr: cfg.AdminListen, Handler: &Admin{w: w, st: store, now: time.Now}, ReadHeaderTimeout: 10 * time.Second},
	}
	for _, s := range servers {
		go func(s *http.Server) {
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Fatal(err)
			}
		}(s)
	}
	log.Printf("listening %s (data), %s (metrics), %s (admin); guard %s", cfg.Listen, cfg.MetricsListen, cfg.AdminListen, cfg.GuardURL)
	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range servers {
		s.Shutdown(sctx)
	}
}
