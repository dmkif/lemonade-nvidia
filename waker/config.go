package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

// Duration accepts Go duration strings ("15m", "180s") in JSON.
type Duration struct{ time.Duration }

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	d.Duration = v
	return nil
}

// Config is the ConfigMap lemonade-wake-config (specs/010-on-demand-gpu-power/data-model.md).
type Config struct {
	Listen           string          `json:"listen"`
	MetricsListen    string          `json:"metrics_listen"`
	AdminListen      string          `json:"admin_listen"`
	GuardURL         string          `json:"guard_url"`
	IdleTimeout      Duration        `json:"idle_timeout"`
	MinUptime        Duration        `json:"min_uptime"`
	MinRest          Duration        `json:"min_rest"`
	HoldWaitLimit    Duration        `json:"hold_wait_limit"`
	WakeDeadline     Duration        `json:"wake_deadline"`
	ShutdownDeadline Duration        `json:"shutdown_deadline"`
	WakeLimit        int             `json:"wake_limit"`
	WakeWindow       Duration        `json:"wake_window"`
	FaultedFor       Duration        `json:"faulted_for"`
	FastRetryAfter   Duration        `json:"fast_retry_after"`
	ProbeInterval    Duration        `json:"probe_interval"`
	SwitchInterval   Duration        `json:"switch_interval"`
	WebhookBase      string          `json:"webhook_base"`
	ModelsSeed       json.RawMessage `json:"models_seed"`
	StateConfigMap   string          `json:"state_configmap"`

	// From the environment (Secret lemonade-wake-secrets), never logged.
	WakeID     string `json:"-"`
	ShutdownID string `json:"-"`
}

func defaults() *Config {
	c := &Config{Listen: ":13305", MetricsListen: ":9090", AdminListen: ":9091",
		GuardURL: "http://lemonade.gpu-ai.svc:13305", WakeLimit: 3, StateConfigMap: "lemonade-wake-state"}
	c.IdleTimeout.Duration = 15 * time.Minute
	c.MinUptime.Duration = 20 * time.Minute
	c.MinRest.Duration = 2 * time.Minute
	c.HoldWaitLimit.Duration = 180 * time.Second
	c.WakeDeadline.Duration = 300 * time.Second
	c.ShutdownDeadline.Duration = 600 * time.Second
	c.WakeWindow.Duration = 30 * time.Minute
	c.FaultedFor.Duration = 30 * time.Minute
	c.FastRetryAfter.Duration = 120 * time.Second
	c.ProbeInterval.Duration = 10 * time.Second
	c.SwitchInterval.Duration = 30 * time.Second
	return c
}

func LoadConfig(path string) (*Config, error) {
	c := defaults()
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(b, c); err != nil {
			return nil, fmt.Errorf("config: %w", err)
		}
	}
	c.WakeID, c.ShutdownID = os.Getenv("WEBHOOK_WAKE_ID"), os.Getenv("WEBHOOK_SHUTDOWN_ID")
	if c.WebhookBase != "" && (c.WakeID == "" || c.ShutdownID == "") {
		return nil, errors.New("WEBHOOK_WAKE_ID and WEBHOOK_SHUTDOWN_ID must be set when webhook_base is set")
	}
	if len(c.ModelsSeed) == 0 {
		c.ModelsSeed = json.RawMessage(`{"object":"list","data":[]}`)
	}
	return c, nil
}
