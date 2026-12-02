package main

import (
	"context"
	"fmt"
	"net/http"
)

// HAController calls the Home Assistant webhooks. The webhook IDs are secrets: never log the URL.
type HAController struct {
	base, wakeID, shutdownID string
	c                        *http.Client
}

func (h *HAController) post(ctx context.Context, id string) error {
	req, err := http.NewRequestWithContext(ctx, "POST", h.base+id, nil)
	if err != nil {
		return fmt.Errorf("build request")
	}
	resp, err := h.c.Do(req)
	if err != nil {
		return fmt.Errorf("webhook not reachable") // the error text would contain the URL
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("webhook answered %d", resp.StatusCode)
	}
	return nil
}

func (h *HAController) Wake(ctx context.Context) error     { return h.post(ctx, h.wakeID) }
func (h *HAController) Shutdown(ctx context.Context) error { return h.post(ctx, h.shutdownID) }
