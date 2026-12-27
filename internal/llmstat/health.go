package llmstat

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// healthBusyStatus is the llama-server /health status string (also nested under
// "error.message" in newer fork builds) that means every slot is generating.
const healthBusyStatus = "no slot available"

// healthResponse mirrors the subset of llama-server /health we consume. Status
// carries the classic flat form; Error.Message carries the newer nested form for
// the same conditions (loading / no slot available / OOM).
type healthResponse struct {
	Status string `json:"status"`
	Error  *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// HealthBusy reports whether the llama-server on 127.0.0.1:port is busy (a slot
// is generating right now). A busy status makes the slot busy; an ok, loading,
// or error status makes it free. ok is false on any read failure — refused
// connection, timeout, non-200, or an undecodable body — so the caller keeps its
// last good reading instead of treating a failed probe as "free". The port is
// learned from the parent's /proc cmdline (D-2); this only probes the learned
// port, never a fixed or scanned one.
func HealthBusy(ctx context.Context, client *http.Client, port int) (bool, bool) {
	if client == nil {
		client = http.DefaultClient
	}

	url := fmt.Sprintf("http://127.0.0.1:%d/health", port)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return false, false
	}

	resp, err := client.Do(req)
	if err != nil {
		return false, false
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return false, false
	}

	var parsed healthResponse

	decodeErr := json.NewDecoder(resp.Body).Decode(&parsed)
	if decodeErr != nil {
		return false, false
	}

	return busySlotStatus(parsed), true
}

// busySlotStatus reports whether a /health answer means every slot is busy,
// checking both the flat status and the newer nested error.message.
func busySlotStatus(resp healthResponse) bool {
	if resp.Status == healthBusyStatus {
		return true
	}

	if resp.Error != nil {
		return resp.Error.Message == healthBusyStatus
	}

	return false
}
