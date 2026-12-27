// Package console serves the node's web UI on its own port. It is a thin
// transport layer — all state lives behind the callbacks in Config.
package console

import (
	"context"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/httpsrv"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/occupied"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

//go:embed index.html routing.html
var files embed.FS

// consoleMaxBody caps mutating form bodies; same value as ingress.probeCap
// but different semantics (form bodies vs. routing probe) — keep separate.
const consoleMaxBody = 64 * 1024

// Config wires the console to the running node; nil callbacks render empty
// views and fail mutations with 503.
type Config struct {
	Addr string // e.g. "127.0.0.1:8081"

	// CertFile/KeyFile enable a TLS listener when both are set (protecting
	// Basic Auth credentials in transit); either alone is invalid.
	CertFile string
	KeyFile  string

	// BasicAuth requires HTTP Basic Auth on every route; the password is
	// compared in constant time — provide it via env or a _FILE, not argv.
	BasicAuth *BasicAuthConfig

	DB     *store.Store // read-only access for the settings list
	Table  *membership.Table
	Self   func() tunnelfb.NodeStateInfo
	Models func() []tunnelfb.ModelEntry // local registry snapshot

	// SelfAddr is this node's advertised QUIC address (host:port), or "".
	SelfAddr func() string

	// Occupied reports the detector status; SetOccupied applies the manual override.
	Occupied    func() occupied.Status
	SetOccupied func(occupied bool) error

	// SetShare applies the share (inbound routing) opt-out and persists it; Shared reports the current value.
	Shared   func() bool
	SetShare func(shared bool) error

	// SetSetting writes a cluster setting as this node; version bump and
	// generation bump happen on the runtime side (replicates via state sync).
	SetSetting func(key, value string) error

	// RoutingRules returns the active rules for the editor; nil-safe.
	// SetRoutingRules persists the full set as this node (console is
	// transport-only; the runtime marshals, validates and replicates it).
	RoutingRules    func() []router.RoutingRule
	SetRoutingRules func(rules []router.RoutingRule) error
}

// BasicAuthConfig holds the single credential pair that unlocks the console.
type BasicAuthConfig struct {
	Username string
	Password string
}

// New builds the console HTTP handler (routes only).
func New(cfg Config) http.Handler {
	page := template.Must(template.ParseFS(files, "index.html"))
	routingPage := template.Must(template.ParseFS(files, "routing.html"))

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)

			return
		}

		renderPage(r.Context(), w, page, cfg)
	})
	mux.HandleFunc("/routing", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/routing" {
			http.NotFound(w, r)

			return
		}

		renderPage(r.Context(), w, routingPage, cfg)
	})
	mux.HandleFunc("/api/state", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, pageState(r.Context(), cfg))
	})
	mux.HandleFunc("/api/settings", func(w http.ResponseWriter, r *http.Request) {
		handleSetting(w, r, cfg)
	})
	mux.HandleFunc("/api/occupied", func(w http.ResponseWriter, r *http.Request) {
		handleOccupied(w, r, cfg)
	})
	mux.HandleFunc("/api/share", func(w http.ResponseWriter, r *http.Request) {
		handleShare(w, r, cfg)
	})
	mux.HandleFunc("/api/routing", func(w http.ResponseWriter, r *http.Request) {
		handleRouting(w, r, cfg)
	})

	handler := http.Handler(mux)

	if cfg.BasicAuth != nil {
		handler = basicAuth(handler, *cfg.BasicAuth)
	}

	return handler
}

// basicAuth guards every route with HTTP Basic Auth (constant-time compare).
func basicAuth(next http.Handler, auth BasicAuthConfig) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || !constantTimeEqual(user, auth.Username) || !constantTimeEqual(pass, auth.Password) {
			w.Header().Set("WWW-Authenticate", `Basic realm="ollama node"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)

			return
		}

		next.ServeHTTP(w, r)
	})
}

// constantTimeEqual compares in constant time; length mismatch is not masked
// (both sides are operator-supplied strings of known shape).
func constantTimeEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// serveErrs carries the (single) ListenAndServe result for both the normal
// and shutdown paths.
func listenAndServe(srv *http.Server, cfg Config) error {
	if cfg.CertFile != "" || cfg.KeyFile != "" {
		return srv.ListenAndServeTLS(cfg.CertFile, cfg.KeyFile)
	}

	return srv.ListenAndServe()
}

// ValidateBind refuses a non-loopback bind without credentials: a forged
// page would turn into a successful mutation (CSRF). Basic Auth is exempt;
// TLS is not (it does not stop a same-origin forged POST). Empty addr is accepted.
func ValidateBind(addr string, auth *BasicAuthConfig) error {
	if isLoopback(addr) || auth != nil {
		return nil
	}

	return fmt.Errorf("%w: %q", errRemoteBind, addr)
}

// errRemoteBind is the base error for a console exposed off loopback without
// credentials (a CSRF exposure); the bind address is added by ValidateBind.
var errRemoteBind = errors.New(
	"bind is reachable off the local host without Basic Auth; set -console-user or bind 127.0.0.1 (CSRF risk)",
)

// isLoopback reports whether the host part of addr is loopback; an
// unparseable addr is treated as safe (the check only fires on a real remote bind).
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return true
	}

	ip := net.ParseIP(host)

	return ip == nil || ip.IsLoopback()
}

// Serve blocks while serving the console; canceling ctx shuts down gracefully
// and returns nil. With CertFile/KeyFile both set, the listener uses TLS.
func Serve(ctx context.Context, cfg Config) error {
	err := ValidateBind(cfg.Addr, cfg.BasicAuth)
	if err != nil {
		return err
	}

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           New(cfg),
		ReadHeaderTimeout: httpsrv.ReadHeaderTimeout,
		IdleTimeout:       httpsrv.IdleTimeout,
	}

	if cfg.BasicAuth != nil {
		slog.Info("console: listening", "addr", cfg.Addr, "tls", cfg.CertFile != "", "basic_auth", true)
	} else {
		slog.Info("console: listening", "addr", cfg.Addr)
	}

	serveErrs := make(chan error, 1)
	go func() {
		serveErrs <- listenAndServe(srv, cfg)
	}()

	select {
	case err := <-serveErrs:
		return serveResult(err)
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer cancel()

		shutdownErr := srv.Shutdown(sctx)

		return errors.Join(serveResult(<-serveErrs), shutdownErr)
	}
}

// shutdownTimeout bounds the graceful drain after ctx is canceled.
const shutdownTimeout = 3 * time.Second

// serveResult maps the expected clean-shutdown error to nil.
func serveResult(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}

	return err
}

// peerView is one row of the topology table.
type peerView struct {
	ID           string  `json:"id"`
	Addr         string  `json:"addr"`
	Generation   uint64  `json:"generation"`
	Alive        bool    `json:"alive"`
	LoadPercent  uint8   `json:"load_percent"`
	Load1        float32 `json:"load1"`
	GPUPercent   uint8   `json:"gpu_percent"`
	GPUName      string  `json:"gpu_name"`
	VRAMUsedMB   uint64  `json:"vram_used_mb"`
	VRAMTotalMB  uint64  `json:"vram_total_mb"`
	RAMUsedMB    uint64  `json:"ram_used_mb"`
	RAMTotalMB   uint64  `json:"ram_total_mb"`
	SwapUsedMB   uint64  `json:"swap_used_mb"`
	SwapTotalMB  uint64  `json:"swap_total_mb"`
	UserOccupied bool    `json:"user_occupied"`
	Shared       bool    `json:"shared"`
	ModelCount   int     `json:"model_count"`
	LastSeen     string  `json:"last_seen"`
}

// pageData feeds the dashboard template; it doubles as the /api/state body.
type pageData struct {
	Self      tunnelfb.NodeStateInfo `json:"self"`
	SelfAddr  string                 `json:"self_addr"`
	Peers     []peerView             `json:"peers"`
	Models    []tunnelfb.ModelEntry  `json:"models"`
	Settings  []store.Setting        `json:"settings"`
	Events    []store.RouteEvent     `json:"events"`
	Occupied  occupied.Status        `json:"occupied"`
	Shared    bool                   `json:"shared"`
	UpdatedAt string                 `json:"updated_at"`
	Routing   []router.RoutingRule   `json:"routing_rules"`
}

// eventsLimit caps how many routing-history rows the console reads.
const eventsLimit = 50

func pageState(ctx context.Context, cfg Config) pageData {
	now := time.Now()

	var self tunnelfb.NodeStateInfo
	if cfg.Self != nil {
		self = cfg.Self()
	}

	data := pageData{
		Self:      self,
		SelfAddr:  selfAddr(cfg),
		Peers:     peerViews(cfg.Table, now),
		Settings:  []store.Setting{},
		Events:    []store.RouteEvent{},
		Occupied:  occupied.Status{Occupied: false, Manual: false},
		Shared:    true,
		Models:    []tunnelfb.ModelEntry{},
		Routing:   []router.RoutingRule{},
		UpdatedAt: now.Format(time.RFC3339),
	}

	if cfg.Models != nil || cfg.Table != nil {
		data.Models = aggregate(cfg)
	}

	if cfg.DB != nil {
		settings, err := cfg.DB.Settings(ctx)
		if err != nil {
			slog.Warn("console: list settings", "error", err)
		} else {
			data.Settings = settings
		}

		events, err := cfg.DB.Events(ctx, eventsLimit)
		if err != nil {
			slog.Warn("console: list events", "error", err)
		} else {
			data.Events = events
		}
	}

	if cfg.Occupied != nil {
		data.Occupied = cfg.Occupied()
	}

	if cfg.Shared != nil {
		data.Shared = cfg.Shared()
	}

	if cfg.RoutingRules != nil {
		data.Routing = cfg.RoutingRules()
	}

	return data
}

// selfAddr reads the local advertised address; empty when no supplier is wired.
func selfAddr(cfg Config) string {
	if cfg.SelfAddr == nil {
		return ""
	}

	return cfg.SelfAddr()
}

// aggregate merges the local registry with every alive peer's models.
func aggregate(cfg Config) []tunnelfb.ModelEntry {
	var (
		self  []tunnelfb.ModelEntry
		peers []membership.Peer
	)

	if cfg.Models != nil {
		self = cfg.Models()
	}

	if cfg.Table != nil {
		peers = cfg.Table.Alive(time.Now())
	}

	return router.AggregateModels(self, peers)
}

func peerViews(table *membership.Table, now time.Time) []peerView {
	if table == nil {
		return []peerView{}
	}

	alive := table.Alive(now)
	dead := table.Dead(now)

	// The upper bound is the peer count — sized once so the two merge passes
	// below never reallocate.
	out := make([]peerView, 0, len(alive)+len(dead))

	appendAll := func(peers []membership.Peer, alive bool) {
		for i := range peers {
			out = append(out, buildPeerView(&peers[i], alive, now))
		}
	}

	appendAll(alive, true)
	appendAll(dead, false)

	return out
}

func buildPeerView(peer *membership.Peer, alive bool, now time.Time) peerView {
	view := peerView{
		ID:           peer.ID,
		Addr:         peer.Addr,
		Generation:   peer.Gen,
		Alive:        alive,
		LoadPercent:  0,
		Load1:        0,
		GPUPercent:   0,
		GPUName:      "",
		VRAMUsedMB:   0,
		VRAMTotalMB:  0,
		RAMUsedMB:    0,
		RAMTotalMB:   0,
		SwapUsedMB:   0,
		SwapTotalMB:  0,
		UserOccupied: false,
		Shared:       true,
		ModelCount:   0,
		LastSeen:     "",
	}

	switch {
	case peer.LastSeen.IsZero():
		view.LastSeen = "never"
	default:
		view.LastSeen = now.Sub(peer.LastSeen).Round(time.Second).String()
	}

	if peer.State != nil {
		view.LoadPercent = peer.State.LoadPercent
		view.Load1 = peer.State.Load1
		view.GPUPercent = peer.State.GPUUtilPercent
		view.GPUName = peer.State.GPU
		view.VRAMUsedMB = peer.State.VRAMUsedMB
		view.VRAMTotalMB = peer.State.VRAMTotalMB
		view.RAMUsedMB = peer.State.RAMUsedMB
		view.RAMTotalMB = peer.State.RAMMB
		view.SwapUsedMB = peer.State.SwapUsedMB
		view.SwapTotalMB = peer.State.SwapTotalMB
		view.UserOccupied = peer.State.UserOccupied
		view.Shared = peer.State.Shared
		view.ModelCount = len(peer.State.Models)
	}

	return view
}

func renderPage(ctx context.Context, w http.ResponseWriter, page *template.Template, cfg Config) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")

	err := page.Execute(w, pageState(ctx, cfg))
	if err != nil {
		slog.Warn("console: render", "error", err)
	}
}

// handleSetting applies POSTed key+value as this node's write.
func handleSetting(w http.ResponseWriter, r *http.Request, cfg Config) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, consoleMaxBody)

	key := r.FormValue("key")
	value := r.FormValue("value")

	if key == "" {
		http.Error(w, "key is required", http.StatusBadRequest)

		return
	}

	if cfg.SetSetting == nil {
		http.Error(w, "settings unavailable", http.StatusServiceUnavailable)

		return
	}

	err := cfg.SetSetting(key, value)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}

	redirectHome(w, r)
}

func handleOccupied(w http.ResponseWriter, r *http.Request, cfg Config) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return
	}

	if cfg.SetOccupied == nil {
		http.Error(w, "occupied toggle unavailable", http.StatusServiceUnavailable)

		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, consoleMaxBody)

	desired, err := parseBool(r.FormValue("occupied"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}

	err = cfg.SetOccupied(desired)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}

	redirectHome(w, r)
}

func handleShare(w http.ResponseWriter, r *http.Request, cfg Config) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return
	}

	if cfg.SetShare == nil {
		http.Error(w, "share toggle unavailable", http.StatusServiceUnavailable)

		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, consoleMaxBody)

	desired, err := parseBool(r.FormValue("shared"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}

	err = cfg.SetShare(desired)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}

	redirectHome(w, r)
}

// errRoutingIndex marks a bad row index in a routing-table mutation.
var errRoutingIndex = errors.New("invalid routing row index")

// errUnknownRoutingAction is returned for a routing edit with no known action.
var errUnknownRoutingAction = errors.New("unknown action")

// handleRouting applies a row-level mutation (add/edit/delete) and persists
// the full resulting set through the runtime (console is transport-only).
func handleRouting(w http.ResponseWriter, r *http.Request, cfg Config) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return
	}

	if cfg.RoutingRules == nil || cfg.SetRoutingRules == nil {
		http.Error(w, "routing editor unavailable", http.StatusServiceUnavailable)

		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, consoleMaxBody)

	action := r.FormValue("action")

	rules, err := mutateRoutingRules(action, cfg.RoutingRules(), router.RoutingRule{
		Model:         r.FormValue("model"),
		TargetNode:    r.FormValue("target_node"),
		FallbackNode:  r.FormValue("fallback_node"),
		FallbackModel: r.FormValue("fallback_model"),
	}, r.FormValue("index"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}

	setErr := cfg.SetRoutingRules(rules)
	if setErr != nil {
		http.Error(w, setErr.Error(), http.StatusInternalServerError)

		return
	}

	redirectTo(w, "/routing")
}

func redirectTo(w http.ResponseWriter, path string) {
	w.Header().Set("Location", path)
	w.WriteHeader(http.StatusSeeOther)
}

func redirectHome(w http.ResponseWriter, _ *http.Request) {
	redirectTo(w, "/")
}

// mutateRoutingRules applies a row mutation (add/edit/delete) to a copy of the
// rules; edit/delete target the row at index (unused for add).
func mutateRoutingRules(
	action string,
	rules []router.RoutingRule,
	rule router.RoutingRule,
	idxRaw string,
) ([]router.RoutingRule, error) {
	switch action {
	case "add":
		return append(rules, rule), nil
	case "edit":
		idx, err := routingIndex(idxRaw, len(rules))
		if err != nil {
			return nil, err
		}

		rules[idx] = rule

		return rules, nil
	case "delete":
		idx, err := routingIndex(idxRaw, len(rules))
		if err != nil {
			return nil, err
		}

		return append(rules[:idx], rules[idx+1:]...), nil
	default:
		return nil, errUnknownRoutingAction
	}
}

// routingIndex parses a 0-based row index and rejects out-of-range values.
func routingIndex(raw string, n int) (int, error) {
	idx, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%w: %q", errRoutingIndex, raw)
	}

	if idx < 0 || idx >= n {
		return 0, fmt.Errorf("%w: %d (have %d rows)", errRoutingIndex, idx, n)
	}

	return idx, nil
}

// parseBool accepts the usual truthy spellings for form fields.
func parseBool(raw string) (bool, error) {
	parsed, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid boolean %q: %w", raw, err)
	}

	return parsed, nil
}

func writeJSON(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")

	err := json.NewEncoder(w).Encode(data)
	if err != nil {
		slog.Warn("console: encode", "error", err)
	}
}
