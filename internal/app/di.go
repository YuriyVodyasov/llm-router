package app

import (
	"context"
	"errors"
	"fmt"
	"net"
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

// errLegacyMode is returned by cluster() and consoleStopper() when the cluster
// is disabled (-no-cluster). It is not a failure: callers treat it as "no
// control plane exists" and must not retry, exit or log it as an error.
var errLegacyMode = errors.New("cluster disabled (-no-cluster)")

// diContainer is the hand-rolled lazy dependency container of the composition
// root. Every field starts nil; a getter creates the dependency on first call
// and caches it, so each dependency exists as a single instance and is created
// only when a consumer actually asks for it. Getters that can fail return
// (value, error) and never os.Exit — the composition root owns the fatal path:
// it drains the partially-started lifecycle and decides the exit code.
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
// its handler. A failed build is not cached: the caller decides how to exit.
func (d *diContainer) gatewaySetup() (gateway.Setup, error) {
	if d.gateway == nil {
		cfg, err := gateway.BuildSetup(
			*d.flags.gateway, *d.flags.gatewayBaseURL, *d.flags.gatewayModels, *d.flags.gatewayAPIKeyFile,
		)
		if err != nil {
			return gateway.Setup{}, fmt.Errorf("build gateway: %w", err)
		}

		d.gateway = &cfg
	}

	return *d.gateway, nil
}

// peerConns loads the client mTLS once and builds the shared per-peer QUIC
// connection cache. The cluster control plane and the ingress data plane use
// the same cache, so all streams to a peer ride a single QUIC connection.
func (d *diContainer) peerConns() (*quicx.ConnCache, error) {
	if d.peerConnCache == nil {
		clientTLS, err := mtls.LoadMTLSConfig(
			"client", *d.flags.clientCert, *d.flags.clientKey, *d.flags.ca, *d.flags.serverName,
		)
		if err != nil {
			return nil, fmt.Errorf("load client mTLS config: %w", err)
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

	return d.peerConnCache, nil
}

// cluster boots the control plane, or returns the errLegacyMode sentinel in
// legacy (-no-cluster) mode — the cluster is never built there. The gateway
// model map is advertised so the router selects this node as a target.
func (d *diContainer) cluster(ctx context.Context) (*cluster.Node, error) {
	if *d.flags.noCluster {
		return nil, errLegacyMode
	}

	if d.clusterNode == nil {
		port, err := listenPort(*d.flags.listen)
		if err != nil {
			return nil, fmt.Errorf("parse QUIC listen address: %w", err)
		}

		peerConns, err := d.peerConns()
		if err != nil {
			return nil, err
		}

		gatewaySetup, err := d.gatewaySetup()
		if err != nil {
			return nil, err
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
			ConnCache:     peerConns,
			EnableQlog:    *d.flags.qlog,
			LocalIP:       nil, // default hostid.PreferredLocalIP
			GatewayModels: gatewaySetup.Models,
		})
		if err != nil {
			return nil, fmt.Errorf("start cluster: %w", err)
		}

		d.clusterNode = node
	}

	return d.clusterNode, nil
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

// consoleStopper launches the web console, or returns the errLegacyMode
// sentinel in legacy mode (no cluster). Console auth/TLS is resolved here; a
// fatal misconfig is returned to the caller, not exited inside the getter, so
// the composition root can drain the already-started cluster before exiting.
func (d *diContainer) consoleStopper(ctx context.Context) (func(context.Context) error, error) {
	node, err := d.cluster(ctx)
	if err != nil && !errors.Is(err, errLegacyMode) {
		return nil, err
	}

	if node == nil {
		return nil, errLegacyMode // legacy mode: console never built
	}

	consoleAuth, consoleCert, consoleKey, consoleErr := console.Security(
		*d.flags.consoleUser, *d.flags.consolePasswordFile, *d.flags.consoleCert, *d.flags.consoleKey,
	)
	if consoleErr != nil {
		return nil, fmt.Errorf("console security: %w", consoleErr)
	}

	// A console published past loopback with no credentials is a CSRF
	// exposure; refuse it like the other fatal console misconfigs. An empty
	// addr disables the console, so only a real bind is checked.
	if *d.flags.consoleAddr != "" {
		err := console.ValidateBind(*d.flags.consoleAddr, consoleAuth)
		if err != nil {
			return nil, fmt.Errorf("console bind rejected: %w", err)
		}
	}

	return startConsole(ctx, node, *d.flags.consoleAddr, consoleAuth, consoleCert, consoleKey), nil
}

// ingressConfig builds the ingress role's config once: the legacy single-
// egress mode in pure tunnel mode, the router mode in cluster mode.
func (d *diContainer) ingressConfig(ctx context.Context) (ingress.Config, error) {
	if d.ingressCfg != nil {
		return *d.ingressCfg, nil
	}

	cfg, err := d.buildIngressConfig(ctx)
	if err != nil {
		return ingress.Config{}, err
	}

	d.ingressCfg = &cfg

	return cfg, nil
}

// buildIngressConfig builds the config per the mode: the router config in
// cluster mode, the legacy single-egress config in pure tunnel mode.
func (d *diContainer) buildIngressConfig(ctx context.Context) (ingress.Config, error) {
	node, err := d.cluster(ctx)
	if err != nil && !errors.Is(err, errLegacyMode) {
		return ingress.Config{}, err
	}

	if node == nil {
		return d.legacyIngressConfig()
	}

	return d.routerIngressConfig(node), nil
}

// legacyIngressConfig builds the pure-tunnel config: no cluster providers,
// the shared peer-conn cache.
func (d *diContainer) legacyIngressConfig() (ingress.Config, error) {
	peerConns, err := d.peerConns()
	if err != nil {
		return ingress.Config{}, err
	}

	return ingress.Config{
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
		PeerConns:       peerConns,
	}, nil
}

// routerIngressConfig builds the cluster-router config: live peers, routing
// table, load observer and event recorder from the control plane.
func (d *diContainer) routerIngressConfig(node *cluster.Node) ingress.Config {
	return ingress.Config{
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

// egressConfig builds the egress role's config once: the attach closure lets
// the control plane read live load for its announcements; it is nil in legacy
// mode. The gateway handler is nil when the gateway is disabled.
func (d *diContainer) egressConfig(ctx context.Context) (egress.Config, error) {
	if d.egressCfg == nil {
		node, err := d.cluster(ctx)
		if err != nil && !errors.Is(err, errLegacyMode) {
			return egress.Config{}, err
		}

		var attach func(*egress.Server)

		if node != nil {
			attach = func(s *egress.Server) {
				node.AttachTunnelLoad(s)
			}
		}

		setup, err := d.gatewaySetup()
		if err != nil {
			return egress.Config{}, err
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
			Gateway:     setup.Handler,
		}
	}

	return *d.egressCfg, nil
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
