package ingress

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/store"
)

func TestRecordEventSkipsModellessRequests(t *testing.T) {
	upstream := fakeOllama(t, "{}")
	defer upstream.Close()

	var recorded []store.RouteEvent

	srv := routerServer(t, upstream.URL, nil)
	srv.cfg.RecordEvent = func(e store.RouteEvent) { recorded = append(recorded, e) }

	rec := httptest.NewRecorder()

	req := httptest.NewRequest(http.MethodGet, "/api/version", http.NoBody)
	req.RequestURI = "/api/version"

	srv.handleHTTP(rec, req)

	assert.Empty(t, recorded, "model-less endpoints must stay out of the history")
}

func TestRecordEventRecordsLocalDecision(t *testing.T) {
	upstream := fakeOllama(t, "{}")
	defer upstream.Close()

	var recorded []store.RouteEvent

	srv := routerServer(t, upstream.URL, nil)
	srv.cfg.RecordEvent = func(e store.RouteEvent) { recorded = append(recorded, e) }

	rec := httptest.NewRecorder()

	body := `{"model":"llama3.2","prompt":"hi"}`

	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(body))
	req.RequestURI = "/api/generate"

	srv.handleHTTP(rec, req)

	require.Len(t, recorded, 1)

	ev := recorded[0]

	assert.Equal(t, "local", ev.Action)
	assert.Equal(t, "llama3.2", ev.Model)
	assert.Equal(t, "local", ev.Target)
	assert.False(t, ev.Time.IsZero())
}

func TestDecideRemoteReturnsModel(t *testing.T) {
	upstream := fakeOllama(t, "{}")
	defer upstream.Close()

	srv := routerServer(t, upstream.URL, func() []membership.Peer {
		return []membership.Peer{peerAlive("node-b", "10.0.0.9:4433")}
	})

	decision, model := srv.decide(
		httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(`{"model":"m:latest"}`)),
		[]byte(`{"model":"m:latest"}`),
	)

	assert.Equal(t, router.ActionRemote, decision.Action)
	assert.Equal(t, "m:latest", model)
}

func TestRecordEventMapsRemoteDecision(t *testing.T) {
	var got store.RouteEvent

	srv := routerServer(t, "http://127.0.0.1:9", nil)
	srv.cfg.RecordEvent = func(e store.RouteEvent) { got = e }

	decision := router.Decision{
		Action:   router.ActionRemote,
		PeerID:   "node-b",
		PeerAddr: "10.0.0.9:4433",
		Reason:   "model-candidate",
	}

	srv.recordEvent(decision, "m")

	assert.Equal(t, "remote", got.Action)
	assert.Equal(t, "node-b", got.Target)
	assert.Equal(t, "model-candidate", got.Reason)
	assert.Equal(t, "m", got.Model)
}

func TestDecideConsultsRoutingTable(t *testing.T) {
	table := router.NewRoutingTable([]router.RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1"},
	})

	srv := routerServer(t, "http://127.0.0.1:9", func() []membership.Peer {
		return []membership.Peer{peerAlive("gpu-1", "10.0.0.9:4433")}
	})
	srv.cfg.SelfID = func() string { return "ingress-1" }
	srv.cfg.RoutingTable = func() *router.RoutingTable { return table }

	decision, _ := srv.decide(
		httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(`{"model":"llama3.2:70b"}`)),
		[]byte(`{"model":"llama3.2:70b"}`),
	)

	assert.Equal(t, router.ActionRemote, decision.Action)
	assert.Equal(t, "gpu-1", decision.PeerID)
	assert.Equal(t, "rule-target", decision.Reason)
}

func TestDecideRoutingTableTargetIsSelf(t *testing.T) {
	table := router.NewRoutingTable([]router.RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "ingress-1"},
	})

	srv := routerServer(t, "http://127.0.0.1:9", nil)
	srv.cfg.SelfID = func() string { return "ingress-1" }
	srv.cfg.RoutingTable = func() *router.RoutingTable { return table }

	decision, _ := srv.decide(
		httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(`{"model":"llama3.2:70b"}`)),
		[]byte(`{"model":"llama3.2:70b"}`),
	)

	assert.Equal(t, router.ActionLocal, decision.Action)
	assert.Equal(t, "rule-target-self", decision.Reason)
}
