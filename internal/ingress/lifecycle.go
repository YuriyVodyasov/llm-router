package ingress

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/httpsrv"
	"github.com/YuriyVodyasov/llm-router/internal/ingress/tags"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/transport"
)

// httpDrainTimeout bounds the graceful drain of local HTTP requests after
// the serving context is canceled.
const httpDrainTimeout = 10 * time.Second

func Run(ctx context.Context, cfg Config) error {
	srv, mux, err := newServer(cfg)
	if err != nil {
		return err
	}

	httpListener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.HTTPListen)
	if err != nil {
		return fmt.Errorf("listen HTTP %s: %w", cfg.HTTPListen, err)
	}

	if cfg.OnListening != nil {
		cfg.OnListening("http", httpListener.Addr().String())
	}

	// The metrics server runs on its own goroutine; joinMetrics returns a wait
	// that keeps run from returning while the port is still bound.
	metricsDone := joinMetrics(ctx, cfg.MetricsAddr, cfg.OnListening)

	httpSrv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: httpReadHeaderTimeout,
		IdleTimeout:       httpsrv.IdleTimeout,
		// WriteTimeout is left 0 on purpose: a generation streams
		// indefinitely, so a write deadline would abort real long
		// responses.
	}

	mode := "router"
	if cfg.EgressAddr != "" {
		mode = "legacy egress " + cfg.EgressAddr
	}

	slog.Info("ingress: HTTP listening", "addr", httpListener.Addr().String(), "mode", mode)

	serveErrs := make(chan error, 1)
	go func() {
		serveErrs <- httpSrv.Serve(httpListener)
	}()

	select {
	case err := <-serveErrs:
		// Abnormal listen failure: the metrics goroutine is a sibling, orphaning
		// it is fine here (a role that fails is terminating the process anyway).
		return serveResult(err)
	case <-ctx.Done():
		// WithoutCancel: rootCtx is already canceled here, but the drain
		// needs its own live budget.
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), httpDrainTimeout)
		defer cancel()

		// Drain local HTTP first (each in-flight request holds its tunnel
		// stream), then release pooled upstream connections and cached peer
		// connections.
		shutdownErr := httpSrv.Shutdown(dctx)

		srv.client.CloseIdleConnections()
		srv.peers.CloseAll()

		return metricsDone(errors.Join(serveResult(<-serveErrs), shutdownErr))
	}
}

// joinMetrics starts the metrics server (when addr is set) and returns a join
// that waits, bounded by metrics.ShutdownTimeout, for its drain before
// reporting err. A nil addr returns a pass-through join.
func joinMetrics(ctx context.Context, addr string, onListening func(kind, addr string)) func(error) error {
	if addr == "" {
		return func(err error) error { return err }
	}

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		slog.Warn("ingress: metrics listen", "error", err)

		return func(err error) error { return err }
	}

	if onListening != nil {
		onListening("metrics", listener.Addr().String())
	}

	done := make(chan struct{})

	go func() {
		err := metrics.ServeListener(ctx, listener)
		if err != nil {
			slog.Warn("metrics server", "error", err)
		}

		close(done)
	}()

	return func(err error) error {
		select {
		case <-done:
		case <-time.After(metrics.ShutdownTimeout):
			slog.Warn("ingress: metrics server did not stop in time", "grace", metrics.ShutdownTimeout.String())
		}

		return err
	}
}

// serveResult maps the expected clean-shutdown error to nil.
func serveResult(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}

	return err
}

// New builds the ingress runtime and returns its root HTTP handler without
// binding any port. Exported so tests and embeddings can serve it on their
// own listener.
func New(cfg Config) (http.Handler, error) {
	// The embed API returns a bare handler without a metrics server; callers
	// that want metrics use Run, which owns the server's lifecycle.
	_, mux, err := newServer(cfg)
	if err != nil {
		return nil, err
	}

	return mux, nil
}

func newServer(cfg Config) (*server, *http.ServeMux, error) {
	peers := cfg.PeerConns
	if peers == nil {
		var err error

		peers, err = newPrivatePeerCache(cfg)
		if err != nil {
			return nil, nil, err
		}
	}

	var localBase *url.URL

	if cfg.LocalOllamaURL != "" {
		parsed, parseErr := url.Parse(cfg.LocalOllamaURL)
		if parseErr != nil {
			return nil, nil, fmt.Errorf("parse local Ollama URL: %w", parseErr)
		}

		localBase = parsed
	}

	maxBody := MaxBodyDefault
	if cfg.MaxBody > 0 {
		maxBody = cfg.MaxBody
	}

	srv := &server{
		cfg:     cfg,
		maxBody: maxBody,
		peers:   peers,
		tags:    nil,
		client: &http.Client{
			// No overall Timeout: generation streams indefinitely.
			// zero values mirror DefaultTransport; only the header bound is intentional
			Transport: &http.Transport{
				ResponseHeaderTimeout: transport.UpstreamHeaderTimeout,
			},
		},
		reqID:       atomic.Uint64{},
		pullMu:      sync.Mutex{},
		pullFlights: make(map[string]*pullFlight),
		localBase:   localBase,
	}

	// The /api/tags cache is only built in router mode: legacy mode proxies
	// /api/tags to the egress, so no cache exists there.
	if cfg.EgressAddr == "" {
		srv.tags = tags.New(srv, tags.DefaultTTL)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", srv.handleHTTP)

	return srv, mux, nil
}

// newPrivatePeerCache loads the ingress client mTLS and builds a private
// per-peer connection cache with the tunnel metrics wired. Used only when the
// composition root did not inject a shared cache (cluster mode shares one
// cache between the control and data planes).
func newPrivatePeerCache(cfg Config) (*quicx.ConnCache, error) {
	tlsConf, err := mtls.LoadMTLSConfig("client", cfg.CertFile, cfg.KeyFile, cfg.CAFile, cfg.ServerName)
	if err != nil {
		return nil, fmt.Errorf("load mTLS config: %w", err)
	}

	peers := quicx.NewConnCache(tlsConf, cfg.EnableQlog)

	peers.OnDial = func(fail bool) {
		result := metrics.ResultOK

		if fail {
			result = metrics.ResultFail
		}

		metrics.PeerDials.WithLabelValues(result).Inc()
	}

	peers.OnDrop = metrics.ConnDrops.Inc

	return peers, nil
}
