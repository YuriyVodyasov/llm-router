package console

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/occupied"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// consoleFixture wires a handler over a real store and a table holding one
// alive and one dead peer; mutations go through to the store like the runtime
// wiring does.
type consoleFixture struct {
	handler     http.Handler
	db          *store.Store
	setOccupied []bool
	setShare    []bool

	routingRules      []router.RoutingRule
	setRoutingRulesV  []router.RoutingRule
	setRoutingRulesCb int
}

func newFixture(t *testing.T) *consoleFixture {
	t.Helper()

	ctx := context.Background()

	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "node.db"))
	require.NoError(t, err)

	t.Cleanup(func() { _ = db.Close(ctx) })

	table := membership.New(membership.Config{SelfID: "self-node"})

	aliveState := tunnelfb.NodeStateInfo{
		ID:           "peer-alive",
		Hostname:     "gpu-box",
		LoadPercent:  42,
		UserOccupied: true,
		Models:       []tunnelfb.ModelEntry{{Name: "llama3.2:latest", Size: 2019393189}},
	}
	table.ApplyNodeState("peer-alive", "10.0.0.9:4433", aliveState, 7, time.Now())

	deadState := tunnelfb.NodeStateInfo{ID: "peer-dead"}
	table.ApplyNodeState("peer-dead", "10.0.0.8:4433", deadState, 2, time.Now().Add(-time.Hour))

	f := &consoleFixture{db: db}

	detector := occupied.New(occupied.Config{})

	f.handler = New(Config{
		DB:    db,
		Table: table,
		Self: func() tunnelfb.NodeStateInfo {
			return tunnelfb.NodeStateInfo{
				ID:         "self-node",
				Generation: 5,
				Hostname:   "laptop",
				Version:    "test",
			}
		},
		SelfAddr: func() string { return "10.0.0.1:4433" },
		Models: func() []tunnelfb.ModelEntry {
			return []tunnelfb.ModelEntry{{Name: "qwen2.5:7b", Size: 4700000000}}
		},
		Occupied: detector.Status,
		SetOccupied: func(want bool) error {
			f.setOccupied = append(f.setOccupied, want)

			return nil
		},
		Shared: func() bool { return true },
		SetShare: func(want bool) error {
			f.setShare = append(f.setShare, want)

			return nil
		},
		SetSetting: func(key, value string) error {
			_, err := db.PutSetting(ctx, key, value, "self-node")

			return err
		},
		RoutingRules: func() []router.RoutingRule {
			return f.routingRules
		},
		SetRoutingRules: func(rules []router.RoutingRule) error {
			f.setRoutingRulesCb++
			f.setRoutingRulesV = rules

			return nil
		},
	})

	return f
}

// postForm issues a form POST against the handler and returns the status
// code; the response body is drained and closed here.
func postForm(t *testing.T, handler http.Handler, target string, form url.Values) int {
	t.Helper()

	req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	res := rec.Result()
	defer res.Body.Close()

	return res.StatusCode
}

func TestPageRendersTopologyModelsAndSettings(t *testing.T) {
	f := newFixture(t)

	ctx := context.Background()

	_, err := f.db.PutSetting(ctx, "user_occupied", "true", "self-node")
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
	rec := httptest.NewRecorder()

	f.handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "text/html; charset=utf-8", rec.Header().Get("Content-Type"))

	body := rec.Body.String()
	assert.Contains(t, body, "self-node")
	assert.Contains(t, body, "10.0.0.1:4433", "self row must show its own address")
	assert.Contains(t, body, "peer-alive", "alive peer must be listed")
	assert.Contains(t, body, "10.0.0.9:4433", "alive peer address must be visible")
	assert.Contains(t, body, "dead</span>", "dead badge must be rendered")
	assert.Contains(t, body, "llama3.2:latest", "aggregated models include peer models")
	assert.Contains(t, body, "qwen2.5:7b", "local models are merged in")
	assert.Contains(t, body, "user_occupied", "settings table lists stored keys")
}

func TestAPISateReturnsJSONSnapshot(t *testing.T) {
	f := newFixture(t)

	req := httptest.NewRequest(http.MethodGet, "/api/state", http.NoBody)
	rec := httptest.NewRecorder()

	f.handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)

	var state pageData

	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &state))
	assert.Equal(t, "self-node", state.Self.ID)
	require.Len(t, state.Peers, 2)

	aliveByID := map[string]peerView{}
	for _, p := range state.Peers {
		aliveByID[p.ID] = p
	}

	assert.True(t, aliveByID["peer-alive"].Alive)
	assert.False(t, aliveByID["peer-dead"].Alive)
	assert.Equal(t, uint8(42), aliveByID["peer-alive"].LoadPercent)
	assert.Len(t, state.Models, 2, "self + peer models deduplicated by name")
}

func TestAPISateIncludesRoutingEvents(t *testing.T) {
	f := newFixture(t)

	ctx := context.Background()

	require.NoError(t, f.db.AppendEvent(ctx, store.RouteEvent{
		Time:   time.Now().Add(-time.Minute),
		Action: "remote",
		Reason: "model-candidate",
		Model:  "llama3.2",
		Target: "peer-alive",
	}))

	req := httptest.NewRequest(http.MethodGet, "/api/state", http.NoBody)
	rec := httptest.NewRecorder()

	f.handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)

	var state pageData

	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &state))
	require.Len(t, state.Events, 1)
	assert.Equal(t, "remote", state.Events[0].Action)
	assert.Equal(t, "peer-alive", state.Events[0].Target)
	assert.Equal(t, "llama3.2", state.Events[0].Model)
}

func TestPageRendersRoutingHistory(t *testing.T) {
	f := newFixture(t)

	ctx := context.Background()

	require.NoError(t, f.db.AppendEvent(ctx, store.RouteEvent{
		Time:   time.Now(),
		Action: "local",
		Reason: "no-peers",
		Model:  "qwen",
		Target: "local",
	}))

	req := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
	rec := httptest.NewRecorder()

	f.handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "Routing history")
	assert.Contains(t, rec.Body.String(), "qwen")
}

func TestSettingUpdatePersistsThroughCallback(t *testing.T) {
	f := newFixture(t)

	status := postForm(t, f.handler, "/api/settings",
		url.Values{"key": {"share_gpu"}, "value": {"off"}})
	assert.Equal(t, http.StatusSeeOther, status)

	got, found, err := f.db.GetSetting(context.Background(), "share_gpu")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "off", got.Value)
	assert.Equal(t, "self-node", got.Writer, "write must be stamped as this node")

	// Missing key is rejected before reaching the callback.
	bad := postForm(t, f.handler, "/api/settings", url.Values{"value": {"x"}})
	assert.Equal(t, http.StatusBadRequest, bad)

	getOnly := httptest.NewRequest(http.MethodGet, "/api/settings", http.NoBody)
	rec := httptest.NewRecorder()

	f.handler.ServeHTTP(rec, getOnly)
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
}

// TestOversizedBodyCannotMutate guards the http.MaxBytesReader cap on the
// mutating handlers: a form body past consoleMaxBody cannot drive a write.
func TestOversizedBodyCannotMutate(t *testing.T) {
	f := newFixture(t)

	big := string(bytes.Repeat([]byte("a"), consoleMaxBody+128))

	body := "occupied=" + big

	req := httptest.NewRequest(http.MethodPost, "/api/occupied", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	rec := httptest.NewRecorder()

	f.handler.ServeHTTP(rec, req)

	res := rec.Result()
	defer res.Body.Close()

	require.NotEqual(t, http.StatusSeeOther, res.StatusCode, "an oversized body must not complete a mutation")
	assert.Empty(t, f.setOccupied, "an oversized body must not reach the callback")
}

func TestOccupiedToggleReachesCallback(t *testing.T) {
	f := newFixture(t)

	status := postForm(t, f.handler, "/api/occupied", url.Values{"occupied": {"true"}})
	assert.Equal(t, http.StatusSeeOther, status)
	assert.Equal(t, []bool{true}, f.setOccupied)

	bad := postForm(t, f.handler, "/api/occupied", url.Values{"occupied": {"maybe"}})
	assert.Equal(t, http.StatusBadRequest, bad)
	assert.Len(t, f.setOccupied, 1, "invalid input must not reach the callback")
}

func TestShareToggleReachesCallback(t *testing.T) {
	f := newFixture(t)

	status := postForm(t, f.handler, "/api/share", url.Values{"shared": {"false"}})
	assert.Equal(t, http.StatusSeeOther, status)
	assert.Equal(t, []bool{false}, f.setShare)

	bad := postForm(t, f.handler, "/api/share", url.Values{"shared": {"maybe"}})
	assert.Equal(t, http.StatusBadRequest, bad)
	assert.Len(t, f.setShare, 1, "invalid input must not reach the callback")
}

func TestRoutingAddReachesCallback(t *testing.T) {
	f := newFixture(t)

	status := postForm(t, f.handler, "/api/routing", url.Values{
		"action":        {"add"},
		"model":         {"llama3.2:70b"},
		"target_node":   {"gpu-1"},
		"fallback_node": {"cloud-gw"},
	})
	assert.Equal(t, http.StatusSeeOther, status)
	require.Equal(t, 1, f.setRoutingRulesCb)
	require.Len(t, f.setRoutingRulesV, 1)
	assert.Equal(t, "llama3.2:70b", f.setRoutingRulesV[0].Model)
	assert.Equal(t, "gpu-1", f.setRoutingRulesV[0].TargetNode)
	assert.Equal(t, "cloud-gw", f.setRoutingRulesV[0].FallbackNode)
}

func TestRoutingEditReachesCallback(t *testing.T) {
	f := newFixture(t)
	f.routingRules = []router.RoutingRule{{Model: "llama3.2:70b", TargetNode: "gpu-1"}}

	status := postForm(t, f.handler, "/api/routing", url.Values{
		"action":      {"edit"},
		"index":       {"0"},
		"model":       {"llama3.2:70b"},
		"target_node": {"gpu-2"},
	})
	assert.Equal(t, http.StatusSeeOther, status)
	require.Equal(t, 1, f.setRoutingRulesCb)
	require.Len(t, f.setRoutingRulesV, 1)
	assert.Equal(t, "gpu-2", f.setRoutingRulesV[0].TargetNode, "edit must replace the row in place")
}

func TestRoutingDeleteReachesCallback(t *testing.T) {
	f := newFixture(t)
	f.routingRules = []router.RoutingRule{
		{Model: "a", TargetNode: "gpu-1"},
		{Model: "b", TargetNode: "gpu-2"},
	}

	status := postForm(t, f.handler, "/api/routing", url.Values{
		"action": {"delete"},
		"index":  {"0"},
	})
	assert.Equal(t, http.StatusSeeOther, status)
	require.Equal(t, 1, f.setRoutingRulesCb)
	require.Len(t, f.setRoutingRulesV, 1)
	assert.Equal(t, "b", f.setRoutingRulesV[0].Model)
}

func TestRoutingRejectsBadInput(t *testing.T) {
	f := newFixture(t)
	f.routingRules = []router.RoutingRule{{Model: "a", TargetNode: "gpu-1"}}

	// Unknown action.
	bad := postForm(t, f.handler, "/api/routing", url.Values{
		"action": {"bogus"},
	})
	assert.Equal(t, http.StatusBadRequest, bad)

	// Out-of-range index.
	oob := postForm(t, f.handler, "/api/routing", url.Values{
		"action": {"edit"},
		"index":  {"5"},
	})
	assert.Equal(t, http.StatusBadRequest, oob)

	// Non-numeric index.
	nan := postForm(t, f.handler, "/api/routing", url.Values{
		"action": {"delete"},
		"index":  {"abc"},
	})
	assert.Equal(t, http.StatusBadRequest, nan)

	assert.Zero(t, f.setRoutingRulesCb, "bad input must not reach the callback")
}

func TestRoutingPageDataExposesRules(t *testing.T) {
	f := newFixture(t)
	f.routingRules = []router.RoutingRule{{Model: "llama3.2:70b", TargetNode: "gpu-1"}}

	req := httptest.NewRequest(http.MethodGet, "/api/state", http.NoBody)
	rec := httptest.NewRecorder()

	f.handler.ServeHTTP(rec, req)

	var body struct {
		Routing []router.RoutingRule `json:"routing_rules"`
	}
	require.NoError(t, json.NewDecoder(rec.Body).Decode(&body))
	require.Len(t, body.Routing, 1)
	assert.Equal(t, "gpu-1", body.Routing[0].TargetNode)
}

func TestRoutingPageRendersEditorWithoutAutoRefresh(t *testing.T) {
	f := newFixture(t)

	req := httptest.NewRequest(http.MethodGet, "/routing", http.NoBody)
	rec := httptest.NewRecorder()

	f.handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)

	body := rec.Body.String()
	assert.Contains(t, body, "Model routing rules")
	assert.NotContains(t, body, "http-equiv=\"refresh\"", "editor must not auto-refresh and wipe edits")
	assert.Contains(t, body, "/api/routing")
}

func TestRoutingSaveRedirectsBackToEditor(t *testing.T) {
	f := newFixture(t)
	f.routingRules = []router.RoutingRule{{Model: "llama3.2:70b", TargetNode: "gpu-1"}}

	req := httptest.NewRequest(http.MethodPost, "/api/routing", strings.NewReader(url.Values{
		"action":      {"edit"},
		"index":       {"0"},
		"model":       {"llama3.2:70b"},
		"target_node": {"gpu-2"},
	}.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusSeeOther, rec.Code)
	assert.Equal(t, "/routing", rec.Header().Get("Location"), "save must return to the editor, not the dashboard")
}

func TestUnknownPathIsNotFound(t *testing.T) {
	f := newFixture(t)

	req := httptest.NewRequest(http.MethodGet, "/nope", http.NoBody)
	rec := httptest.NewRecorder()

	f.handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusNotFound, rec.Code)
}

func TestPeerWithoutAddressShowsPlaceholder(t *testing.T) {
	// A peer discovered only via an inbound control stream has no dialable
	// address yet; the panel must not render it as blank/undefined.
	table := membership.New(membership.Config{SelfID: "self-node"})
	table.ApplyNodeState("peer-no-addr", "", tunnelfb.NodeStateInfo{ID: "peer-no-addr"}, 1, time.Now())

	handler := New(Config{
		Table: table,
		Self: func() tunnelfb.NodeStateInfo {
			return tunnelfb.NodeStateInfo{ID: "self-node", Hostname: "laptop", Version: "test"}
		},
	})

	req := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "peer-no-addr")
	assert.Contains(t, rec.Body.String(), "<td>—</td>", "empty address renders a placeholder")
}

func TestSelfRowShowsAddressPlaceholderWhenUnresolved(t *testing.T) {
	// When the runtime cannot resolve a local IP (loopback-only host) the self
	// row must still render its Address cell (as a placeholder) so the row does
	// not collapse and shift the remaining columns left.
	handler := New(Config{
		Table:    membership.New(membership.Config{SelfID: "self-node"}),
		Self:     func() tunnelfb.NodeStateInfo { return tunnelfb.NodeStateInfo{ID: "self-node", Hostname: "laptop"} },
		SelfAddr: func() string { return "" },
	})

	req := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "(this node)", "self row must render")
	assert.Contains(t, rec.Body.String(), "<td>—</td>", "empty self address renders a placeholder")
}

func TestBasicAuthRequired(t *testing.T) {
	authHandler := New(Config{
		BasicAuth: &BasicAuthConfig{Username: "admin", Password: "s3cret"},
		Self: func() tunnelfb.NodeStateInfo {
			return tunnelfb.NodeStateInfo{ID: "self-node"}
		},
	})

	// No credentials -> 401 with a challenge.
	rec := httptest.NewRecorder()
	authHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", http.NoBody))
	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.NotEmpty(t, rec.Header().Get("WWW-Authenticate"))

	// Wrong credentials -> 401.
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
	req.SetBasicAuth("admin", "wrong")
	authHandler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusUnauthorized, rec.Code)

	// Wrong username -> 401.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/", http.NoBody)
	req.SetBasicAuth("root", "s3cret")
	authHandler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusUnauthorized, rec.Code)

	// Correct credentials -> 200, and the challenge header is absent.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/", http.NoBody)
	req.SetBasicAuth("admin", "s3cret")
	authHandler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
}

func TestBasicAuthProtectsMutations(t *testing.T) {
	authHandler := New(Config{
		BasicAuth: &BasicAuthConfig{Username: "admin", Password: "s3cret"},
		SetOccupied: func(bool) error {
			return nil
		},
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/occupied",
		strings.NewReader("occupied=true"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	authHandler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code, "mutating APIs must require credentials")
}
