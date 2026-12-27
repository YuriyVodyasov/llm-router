package metrics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/YuriyVodyasov/llm-router/internal/httpsrv"
)

// ShutdownTimeout bounds the graceful drain after the serving context is
// canceled; the ingress and egress roles use the same bound.
const ShutdownTimeout = 2 * time.Second

// Label names shared by the tunnel metrics.
const (
	labelRole   = "role"
	labelMethod = "method"
	labelCode   = "code"
	labelDir    = "direction"
	labelResult = "result"

	labelReason = "reason"
)

// Label values for the role dimension.
const (
	LabelIngress = "ingress"
	LabelEgress  = "egress"
)

// Label values for the direction dimension. "Out" = bytes leaving this role
// toward its peer; "In" = bytes arriving at this role from its peer. The
// egress never emits "in" — all of its bytes go outbound toward the ingress —
// so the two roles are asymmetric by construction.
const (
	DirIn  = "in"
	DirOut = "out"
)

var (
	RequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tunnel_requests_total",
		Help: "Total HTTP requests proxied through the tunnel",
	}, []string{labelRole, labelMethod, labelCode})

	RequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "tunnel_request_duration_seconds",
		Help:    "Request duration in seconds",
		Buckets: prometheus.DefBuckets,
	}, []string{labelRole})

	ActiveStreams = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tunnel_active_streams",
		Help: "Currently open QUIC streams",
	}, []string{labelRole})

	BytesTransferred = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tunnel_bytes_total",
		Help: "Bytes transferred through the tunnel",
	}, []string{labelRole, labelDir})

	WSUpgrades = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tunnel_websocket_upgrades_total",
		Help: "WebSocket upgrade attempts",
	}, []string{labelRole, labelResult})

	RouteDecisions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tunnel_route_decisions_total",
		Help: "Ingress-router decisions by outcome (model-candidate, least-loaded, self-has-model, failover-local, ...)",
	}, []string{"result"})

	PeerDials = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tunnel_peer_dials_total",
		Help: "QUIC connection establishment attempts to peers (control + data planes share the per-peer connection)",
	}, []string{labelResult})

	ConnDrops = promauto.NewCounter(prometheus.CounterOpts{
		Name: "tunnel_peer_conn_drops_total",
		Help: "Cached peer connections discarded after a broken exchange",
	})

	RoutePeers = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tunnel_route_peer_total",
		Help: "Requests forwarded to a cluster peer by decision reason",
	}, []string{labelReason})

	IdentityConflicts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "tunnel_identity_conflicts_total",
		Help: "Detected twin nodes claiming our own node id",
	})

	RouteEventDrops = promauto.NewCounter(prometheus.CounterOpts{
		Name: "tunnel_route_event_drops_total",
		Help: "Routing-history events dropped when the writer queue was full",
	})

	ModelAutoPull = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tunnel_model_autopull_total",
		Help: "On-demand pulls triggered by model-not-found at the serving node",
	}, []string{labelResult})

	OllamaBusy = promauto.NewCounter(prometheus.CounterOpts{
		Name: "tunnel_ollama_busy_total",
		Help: "Local Ollama 'server busy' (HTTP 503, queue full) responses forwarded by the egress role",
	})

	ControlSyncFailures = promauto.NewCounter(prometheus.CounterOpts{
		Name: "tunnel_control_sync_failures_total",
		Help: "Control-plane state sync attempts that failed (timeout, dial, protocol). Does not drop the shared QUIC conn.",
	})
)

// Label values for the result dimension.
const (
	ResultOK      = "ok"
	ResultFail    = "fail"
	ResultAttempt = "attempt"
)

// StatusLabel renders an HTTP status code as the `code` label value of
// RequestsTotal. It is the single owner of the code→label mapping for both
// transport roles (the P2-A regression: one HTTP 502 must never split into
// two series). Codes with no text — including out-of-range codes — map to
// "unknown".
func StatusLabel(code int) string {
	if s := http.StatusText(code); s != "" {
		return s
	}

	return "unknown"
}

func Handler() http.Handler {
	return promhttp.Handler()
}

// Serve blocks while serving /metrics on addr; canceling ctx shuts the
// server down gracefully and Serve returns nil.
func Serve(ctx context.Context, addr string) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen metrics %s: %w", addr, err)
	}

	return ServeListener(ctx, listener)
}

// ServeListener serves /metrics on the ready listener until ctx is canceled,
// then shuts it down gracefully and returns nil. It is the ready-listener
// split of Serve so callers can learn the bound address before serving starts.
func ServeListener(ctx context.Context, listener net.Listener) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", Handler())

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: httpsrv.ReadHeaderTimeout,
	}

	slog.Info("serving metrics", "addr", listener.Addr().String()+"/metrics")

	serveErrs := make(chan error, 1)
	go func() {
		serveErrs <- srv.Serve(listener)
	}()

	select {
	case err := <-serveErrs:
		return serveResult(err)
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ShutdownTimeout)
		defer cancel()

		shutdownErr := srv.Shutdown(sctx)

		return errors.Join(serveResult(<-serveErrs), shutdownErr)
	}
}

// serveResult maps the expected clean-shutdown error to nil.
func serveResult(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}

	return err
}
