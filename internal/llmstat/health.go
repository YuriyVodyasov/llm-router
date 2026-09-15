package llmstat

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// healthBusyStatus is the llama-server /health status meaning every slot is busy.
const healthBusyStatus = "no slot available"

// healthResponse mirrors the subset of /health we consume: the flat Status and
// the newer nested Error.Message for the same conditions.
type healthResponse struct {
	Status string `json:"status"`
	Error  *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// HealthBusy reports whether the llama-server on 127.0.0.1:port is busy. ok is
// false on any read failure so the caller keeps its last good reading; the port
// comes from the parent's /proc cmdline (D-2), never a fixed or scanned one.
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

func busySlotStatus(resp healthResponse) bool {
	if resp.Status == healthBusyStatus {
		return true
	}

	if resp.Error != nil {
		return resp.Error.Message == healthBusyStatus
	}

	return false
}
