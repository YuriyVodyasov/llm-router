package egress

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestNoteBusyStampsLastBusyOnServiceUnavailable: a local-Ollama 503 (its
// scheduler queue is full) stamps lastBusy for the occupied detector and
// counts the OllamaBusy metric; any other status is ignored.
func TestNoteBusyStampsLastBusyOnServiceUnavailable(t *testing.T) {
	srv := &Server{}

	assert.Zero(t, srv.LastBusy(), "no 503 yet: zero timestamp")

	srv.noteBusy(http.StatusOK)
	assert.Zero(t, srv.LastBusy(), "a 200 must not mark the node busy")

	before := time.Now()

	srv.noteBusy(http.StatusServiceUnavailable)

	got := srv.LastBusy()
	assert.False(t, got.IsZero(), "a 503 must stamp lastBusy")
	assert.True(t, got.After(before.Add(-time.Second)), "stamp must be recent")
}

// TestNoteBusyKeepsLatestStamp proves repeated 503s refresh the timestamp so a
// sustained busy peak keeps the node marked busy while the queue is full.
func TestNoteBusyKeepsLatestStamp(t *testing.T) {
	srv := &Server{}

	srv.noteBusy(http.StatusServiceUnavailable)
	first := srv.LastBusy()

	time.Sleep(5 * time.Millisecond)

	srv.noteBusy(http.StatusServiceUnavailable)

	assert.True(t, srv.LastBusy().After(first), "a newer 503 must refresh the stamp")
}
