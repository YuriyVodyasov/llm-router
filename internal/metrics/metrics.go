package metrics

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const metricsReadHeaderTimeout = 5 * time.Second
const shutdownTimeout = 2 * time.Second

// Label names shared by the tunnel metrics.
const (
	labelRole     = "role"
	labelMethod   = "method"
	labelCode     = "code"
	labelDir      = "direction"
	labelResult   = "result"
	labelIngress  = "ingress"
	labelEgress   = "egress"
	dirOut        = "out"
	resultAttempt = "attempt"

	labelReason = "reason"
)

// Tunnel metrics; each is registered once via promauto at package init.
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
)

const (
	ResultOK   = "ok"
	ResultFail = "fail"
)

func Handler() http.Handler {
	return promhttp.Handler()
}

// Serve blocks while serving /metrics on addr; canceling ctx shuts the server
// down gracefully and Serve returns nil.
func Serve(ctx context.Context, addr string) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", Handler())

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: metricsReadHeaderTimeout,
	}

	slog.Info("serving metrics", "addr", addr+"/metrics")

	serveErrs := make(chan error, 1)
	go func() {
		serveErrs <- srv.ListenAndServe()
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

func serveResult(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}

	return err
}
