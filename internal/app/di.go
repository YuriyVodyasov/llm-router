package app

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"

	"github.com/YuriyVodyasov/llm-router/internal/cluster"
	"github.com/YuriyVodyasov/llm-router/internal/console"
	"github.com/YuriyVodyasov/llm-router/internal/egress"
	"github.com/YuriyVodyasov/llm-router/internal/gateway"
	"github.com/YuriyVodyasov/llm-router/internal/ingress"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
)

// diContainer is the hand-rolled lazy dependency container of the composition
// root (ADR-001). Every field starts nil; a getter creates the dependency on
// first call and caches it, so each dependency exists as a single instance and
// is created only when a consumer actually asks for it. Fatal startup errors
// exit inside the getter (the reference pattern); recoverable errors propagate.
//
// The getter graph defines the creation order: ingressConfig and egressConfig
// call cluster(), peerConns() and gatewaySetup(), so the cluster control plane
// is built before the roles that use it.
type diContainer struct {
	flags *nodeFlags

	gateway *gateway.Setup

	peerConnCache *quicx.ConnCache

	clusterNode *cluster.Node

	ingressCfg *ingress.Config
	egressCfg  *egress.Config
}

func newDIContainer(flags *nodeFlags) *diContainer {
	return &diContainer{
		flags:         flags,
		gateway:       nil,
		peerConnCache: nil,
		clusterNode:   nil,
		ingressCfg:    nil,
		egressCfg:     nil,
	}
}

// gatewaySetup resolves the gateway once so both the cluster model registry
// and the egress behavior see the same setup. A disabled gateway never builds
// its handler.
func (d *diContainer) gatewaySetup() gateway.Setup {
	if d.gateway == nil {
		cfg, err := gateway.BuildSetup(
			*d.flags.gateway, *d.flags.gatewayBaseURL, *d.flags.gatewayModels, *d.flags.gatewayAPIKeyFile,
		)
		if err != nil {
			slog.Error("build gateway", "error", err)

			os.Exit(1)
		}

		d.gateway = &cfg
	}

	return *d.gateway
}

// peerConns loads the client mTLS once and builds the shared per-peer QUIC
// connection cache. The cluster control plane and the ingress data plane use
// the same cache, so all streams to a peer ride a single QUIC connection.
func (d *diContainer) peerConns() *quicx.ConnCache {
	if d.peerConnCache == nil {
		clientTLS, err := mtls.LoadMTLSConfig(
			"client", *d.flags.clientCert, *d.flags.clientKey, *d.flags.ca, *d.flags.serverName,
		)
		if err != nil {
			slog.Error("load client mTLS config", "error", err)

			os.Exit(1)
		}

		peers := quicx.NewConnCache(clientTLS, *d.flags.qlog)

		peers.OnDial = func(fail bool) {
			result := metrics.ResultOK

			if fail {
				result = metrics.ResultFail
			}

			metrics.PeerDials.WithLabelValues(result).Inc()
		}

		peers.OnDrop = metrics.ConnDrops.Inc

		d.peerConnCache = peers
	}

	return d.peerConnCache
}

// cluster boots the control plane, or returns nil in legacy (-no-cluster)
// mode — the cluster is never built there. The gateway model map is advertised
// so the router selects this node as a target.
func (d *diContainer) cluster(ctx context.Context) *cluster.Node {
	if *d.flags.noCluster {
		return nil
	}

	if d.clusterNode == nil {
		port, err := listenPort(*d.flags.listen)
		if err != nil {
			slog.Error("parse QUIC listen address", "address", *d.flags.listen, "error", err)

			os.Exit(1)
		}

		node, err := cluster.Start(ctx, cluster.Config{
			DBPath:        *d.flags.dbPath,
			QUICPort:      port,
			BroadcastPort: *d.flags.discoveryPort,
			OllamaURL:     *d.flags.ollamaURL,
			UserMachine:   *d.flags.userMachine,
			ClientCert:    *d.flags.clientCert,
			ClientKey:     *d.flags.clientKey,
			CA:            *d.flags.ca,
			ConnCache:     d.peerConns(),
			EnableQlog:    *d.flags.qlog,
			LocalIP:       nil, // default hostid.PreferredLocalIP
			GatewayModels: d.gatewaySetup().Models,
		})
		if err != nil {
			slog.Error("start cluster", "error", err)

			os.Exit(1)
		}

		d.clusterNode = node
	}

	return d.clusterNode
}

// metricsStopper serves /metrics until the stopper is called, or returns nil
// when -metrics is empty — the metrics server is never started then.
func (d *diContainer) metricsStopper(ctx context.Context) func(context.Context) error {
	if *d.flags.metricsAddr == "" {
		return nil
	}

	metricsCtx, cancelMetrics := context.WithCancel(ctx)

	return metrics.ServeWithStopper(metricsCtx, *d.flags.metricsAddr, cancelMetrics)
}

// consoleStopper launches the web console, or returns nil when the console is
// disabled — in legacy mode (no cluster) or with an empty -console. Console
// auth/TLS is resolved here so fatal misconfigs exit inside the getter.
func (d *diContainer) consoleStopper(ctx context.Context) func(context.Context) error {
	node := d.cluster(ctx)

	if node == nil {
		return nil // legacy mode: console never built
	}

	consoleAuth, consoleCert, consoleKey, consoleErr := console.Security(
		*d.flags.consoleUser, *d.flags.consolePasswordFile, *d.flags.consoleCert, *d.flags.consoleKey,
	)
	if consoleErr != nil {
		slog.Error("console security", "error", consoleErr)

		os.Exit(1)
	}

	// A console published past loopback with no credentials is a CSRF
	// exposure; refuse it like the other fatal console misconfigs. An empty
	// addr disables the console, so only a real bind is checked.
	if *d.flags.consoleAddr != "" {
		err := console.ValidateBind(*d.flags.consoleAddr, consoleAuth)
		if err != nil {
			slog.Error("console bind rejected", "addr", *d.flags.consoleAddr, "error", err)

			os.Exit(1)
		}
	}

	return startConsole(ctx, node, *d.flags.consoleAddr, consoleAuth, consoleCert, consoleKey)
}

// ingressConfig builds the ingress role's config once: the legacy single-
// egress mode in pure tunnel mode, the router mode in cluster mode.
func (d *diContainer) ingressConfig(ctx context.Context) ingress.Config {
	if d.ingressCfg == nil {
		node := d.cluster(ctx)

		if node == nil {
			d.ingressCfg = &ingress.Config{
				HTTPListen:      *d.flags.httpListen,
				EgressAddr:      *d.flags.egressAddr,
				LocalOllamaURL:  "",
				SelfID:          nil,
				SelfModels:      nil,
				Peers:           nil,
				RoutingTable:    nil,
				ObservePeerLoad: nil,
				RecordEvent:     nil,
				CertFile:        *d.flags.clientCert,
				KeyFile:         *d.flags.clientKey,
				CAFile:          *d.flags.ca,
				ServerName:      *d.flags.serverName,
				MaxBody:         *d.flags.maxBody,
				EnableQlog:      *d.flags.qlog,
				MetricsAddr:     "",
				OnListening:     nil,
				PeerConns:       d.peerConns(),
			}
		} else {
			d.ingressCfg = &ingress.Config{
				HTTPListen:      *d.flags.httpListen,
				EgressAddr:      "",
				LocalOllamaURL:  *d.flags.ollamaURL,
				SelfID:          node.SelfID,
				SelfModels:      node.SelfModels,
				Peers:           node.AlivePeers,
				RoutingTable:    node.RoutingTable,
				ObservePeerLoad: node.ObservePeerLoad,
				RecordEvent:     node.RecordEvent,
				CertFile:        *d.flags.clientCert,
				KeyFile:         *d.flags.clientKey,
				CAFile:          *d.flags.ca,
				ServerName:      *d.flags.serverName,
				MaxBody:         *d.flags.maxBody,
				EnableQlog:      *d.flags.qlog,
				MetricsAddr:     "",
				OnListening:     nil,
				PeerConns:       node.Peers(),
			}
		}
	}

	return *d.ingressCfg
}

// egressConfig builds the egress role's config once: the attach closure lets
// the control plane read live load for its announcements; it is nil in legacy
// mode. The gateway handler is nil when the gateway is disabled.
func (d *diContainer) egressConfig(ctx context.Context) egress.Config {
	if d.egressCfg == nil {
		node := d.cluster(ctx)

		var attach func(*egress.Server)

		if node != nil {
			attach = func(s *egress.Server) {
				node.AttachTunnelLoad(s)
			}
		}

		d.egressCfg = &egress.Config{
			ListenAddr:  *d.flags.listen,
			OllamaURL:   *d.flags.ollamaURL,
			CertFile:    *d.flags.serverCert,
			KeyFile:     *d.flags.serverKey,
			CAFile:      *d.flags.ca,
			Allow0RTT:   *d.flags.allow0RTT,
			EnableQlog:  *d.flags.qlog,
			MetricsAddr: "",
			OnListening: nil,
			Control:     d.egressControl(node),
			Attach:      attach,
			Gateway:     d.gatewaySetup().Handler,
		}
	}

	return *d.egressCfg
}

// egressControl adapts the node to egress.Config.Control; nil in legacy mode.
func (d *diContainer) egressControl(node *cluster.Node) egress.ControlStreamHandler {
	if node == nil {
		return nil
	}

	return node.HandleIncoming
}

// listenPort extracts the numeric port from a host:port listen address.
func listenPort(addr string) (int, error) {
	_, port, splitErr := net.SplitHostPort(addr)
	if splitErr != nil {
		return 0, fmt.Errorf("parse listen address %q: %w", addr, splitErr)
	}

	portNum, convErr := strconv.Atoi(port)
	if convErr != nil {
		return 0, fmt.Errorf("parse listen port %q: %w", port, convErr)
	}

	return portNum, nil
}
