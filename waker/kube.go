package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// SwitchStore keeps the operator switches in a ConfigMap so they survive pod restarts.
type SwitchStore interface {
	Load(ctx context.Context) (Switches, error)
	Save(ctx context.Context, s Switches) error
}

const saDir = "/var/run/secrets/kubernetes.io/serviceaccount"

// KubeStore talks to the API server with the pod's ServiceAccount (Role: get/update on one ConfigMap).
type KubeStore struct {
	url string
	c   *http.Client
}

func NewKubeStore(name string) (*KubeStore, error) {
	ns, err := os.ReadFile(saDir + "/namespace")
	if err != nil {
		return nil, err
	}
	ca, err := os.ReadFile(saDir + "/ca.crt")
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca)
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return &KubeStore{
		url: fmt.Sprintf("https://%s:%s/api/v1/namespaces/%s/configmaps/%s", host, port, strings.TrimSpace(string(ns)), name),
		c:   &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}},
	}, nil
}

func (k *KubeStore) do(ctx context.Context, method string, body []byte) ([]byte, error) {
	tok, err := os.ReadFile(saDir + "/token") // re-read: projected tokens rotate
	if err != nil {
		return nil, err
	}
	req, _ := http.NewRequestWithContext(ctx, method, k.url, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(tok)))
	req.Header.Set("Content-Type", "application/json")
	resp, err := k.c.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("%s configmap: %d", method, resp.StatusCode)
	}
	return b, nil
}

func switchesFrom(d map[string]string) Switches {
	return Switches{Hold: d["hold"] == "on", Lock: d["lock"] == "on", HoldSince: d["hold_since"], HoldBy: d["hold_by"],
		LockSince: d["lock_since"], LockBy: d["lock_by"]}
}

func onOff(b bool) string {
	if b {
		return "on"
	}
	return "off"
}

func (k *KubeStore) Load(ctx context.Context) (Switches, error) {
	b, err := k.do(ctx, "GET", nil)
	if err != nil {
		return Switches{}, err
	}
	var cm struct {
		Data map[string]string `json:"data"`
	}
	if err := json.Unmarshal(b, &cm); err != nil {
		return Switches{}, err
	}
	return switchesFrom(cm.Data), nil
}

func (k *KubeStore) Save(ctx context.Context, s Switches) error {
	b, err := k.do(ctx, "GET", nil)
	if err != nil {
		return err
	}
	var cm map[string]any
	if err := json.Unmarshal(b, &cm); err != nil {
		return err
	}
	cm["data"] = map[string]string{"hold": onOff(s.Hold), "hold_since": s.HoldSince, "hold_by": s.HoldBy,
		"lock": onOff(s.Lock), "lock_since": s.LockSince, "lock_by": s.LockBy}
	out, _ := json.Marshal(cm) // keeps resourceVersion: a concurrent edit makes the PUT fail (409)
	_, err = k.do(ctx, "PUT", out)
	return err
}

// syncSwitches reloads the switches periodically (so `kubectl edit` works too).
func syncSwitches(ctx context.Context, w *Waker, st SwitchStore, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if s, err := st.Load(ctx); err == nil {
			w.SetSwitches(s)
		} else {
			logf("switches: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
