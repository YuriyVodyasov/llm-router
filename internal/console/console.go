// Package console serves the node's web UI (cluster topology, models,
// settings, occupied toggle) as a thin transport layer over Config callbacks.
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

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/occupied"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

//go:embed index.html routing.html
var files embed.FS

const consoleReadHeaderTimeout = 5 * time.Second
const consoleMaxBody = 64 * 1024
const consoleIdleTimeout = 2 * time.Minute

// Config wires the console to the running node; nil callbacks make the
// affected view render empty and mutations fail with 503.
type Config struct {
	Addr string // e.g. "127.0.0.1:8081"

	// CertFile/KeyFile enable a TLS listener when both are set (protecting
	// Basic Auth credentials in transit); either alone is invalid.
	CertFile string
	KeyFile  string

	// BasicAuth, when non-nil, requires HTTP Basic Auth on every route; the
	// password is compared in constant time and should come from env/_FILE.
	BasicAuth *BasicAuthConfig

	DB     *store.Store // read-only access for the settings list
	Table  *membership.Table
	Self   func() tunnelfb.NodeStateInfo
	Models func() []tunnelfb.ModelEntry // local registry snapshot

	// SelfAddr is this node's advertised QUIC address (host:port), or "" when
	// none is resolvable.
	SelfAddr func() string

	// Occupied reports the detector status; SetOccupied applies the manual
	// override, persists it and bumps the generation.
	Occupied    func() occupied.Status
	SetOccupied func(occupied bool) error

	// SetShare persists the share (inbound routing) opt-out and bumps the
	// generation; Shared reports the current value.
	Shared   func() bool
	SetShare func(shared bool) error

	// SetSetting writes a cluster setting as this node; version/stamping and
	// generation bumps happen on the runtime side.
	SetSetting func(key, value string) error

	// RoutingRules returns the active routing rules; SetRoutingRules persists a
	// full set. The runtime marshals, validates and replicates it.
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

// basicAuth guards every route with HTTP Basic Auth, comparing in constant time.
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

func constantTimeEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func listenAndServe(srv *http.Server, cfg Config) error {
	if cfg.CertFile != "" || cfg.KeyFile != "" {
		return srv.ListenAndServeTLS(cfg.CertFile, cfg.KeyFile)
	}

	return srv.ListenAndServe()
}

// ValidateBind refuses an off-loopback bind without credentials (CSRF); Basic
// Auth exempts it, TLS alone does not. Empty addr (disabled) is accepted.
func ValidateBind(addr string, auth *BasicAuthConfig) error {
	if isLoopback(addr) || auth != nil {
		return nil
	}

	return fmt.Errorf("%w: %q", errRemoteBind, addr)
}

// errRemoteBind is the base error for an off-loopback bind without credentials.
var errRemoteBind = errors.New(
	"bind is reachable off the local host without Basic Auth; set -console-user or bind 127.0.0.1 (CSRF risk)",
)

// isLoopback reports whether addr's host is loopback; an unparseable addr is safe.
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return true
	}

	ip := net.ParseIP(host)

	return ip == nil || ip.IsLoopback()
}

// Serve blocks while serving the console on cfg.Addr until ctx is canceled.
func Serve(ctx context.Context, cfg Config) error {
	err := ValidateBind(cfg.Addr, cfg.BasicAuth)
	if err != nil {
		return err
	}

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           New(cfg),
		ReadHeaderTimeout: consoleReadHeaderTimeout,
		IdleTimeout:       consoleIdleTimeout,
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

const shutdownTimeout = 3 * time.Second

func serveResult(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}

	return err
}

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

// pageData feeds the dashboard template and doubles as the /api/state body.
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

func selfAddr(cfg Config) string {
	if cfg.SelfAddr == nil {
		return ""
	}

	return cfg.SelfAddr()
}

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

var errRoutingIndex = errors.New("invalid routing row index")

var errUnknownRoutingAction = errors.New("unknown action")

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
