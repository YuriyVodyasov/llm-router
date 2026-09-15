package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/cluster"
	"github.com/YuriyVodyasov/llm-router/internal/console"
	"github.com/YuriyVodyasov/llm-router/internal/egress"
	"github.com/YuriyVodyasov/llm-router/internal/gateway"
	"github.com/YuriyVodyasov/llm-router/internal/ingress"
	"github.com/YuriyVodyasov/llm-router/internal/logging"
	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/pkg/closer"
)

const (
	roleCount = 2

	// defaultDiscoveryPort is the UDP fallback port shared by cluster nodes.
	defaultDiscoveryPort = 44330

	// roleDrainBudget caps waiting for roles to return after shutdown starts.
	roleDrainBudget = 15 * time.Second

	// shutdownBudget bounds the whole ordered CloseALL pass.
	shutdownBudget = 20 * time.Second

	storeCloseTimeout  = 5 * time.Second
	loopsStopTimeout   = 5 * time.Second
	consoleStopTimeout = 8 * time.Second
	metricsStopTimeout = 3 * time.Second
)

type nodeFlags struct {
	listen      *string
	ollamaURL   *string
	httpListen  *string
	egressAddr  *string
	serverCert  *string
	serverKey   *string
	clientCert  *string
	clientKey   *string
	ca          *string
	serverName  *string
	maxBody     *int64
	metricsAddr *string
	qlog        *bool
	allow0RTT   *bool
	noEgress    *bool
	noIngress   *bool
	genCerts    *bool

	noCluster     *bool
	dbPath        *string
	discoveryPort *int
	userMachine   *bool
	consoleAddr   *string
	logLevel      *string

	consoleUser         *string
	consolePasswordFile *string
	consoleCert         *string
	consoleKey          *string

	gateway           *bool
	gatewayBaseURL    *string
	gatewayModels     *string
	gatewayAPIKeyFile *string
}

func registerFlags() *nodeFlags {
	return &nodeFlags{
		listen:      flag.String("listen", "0.0.0.0:4433", "QUIC listen address (egress role)"),
		ollamaURL:   flag.String("ollama", "http://127.0.0.1:11434", "local Ollama base URL (egress role)"),
		httpListen:  flag.String("http", ":11434", "HTTP listen address (ingress role)"),
		egressAddr:  flag.String("egress", "127.0.0.1:4433", "QUIC egress address to dial (ingress role)"),
		serverCert:  flag.String("server-cert", "certs/server.crt", "server certificate (egress role)"),
		serverKey:   flag.String("server-key", "certs/server.key", "server private key (egress role)"),
		clientCert:  flag.String("client-cert", "certs/client.crt", "client certificate (ingress role)"),
		clientKey:   flag.String("client-key", "certs/client.key", "client private key (ingress role)"),
		ca:          flag.String("ca", "certs/ca.crt", "CA certificate for peer verification"),
		serverName:  flag.String("server-name", "egress", "expected server name / SNI (ingress role)"),
		maxBody:     flag.Int64("max-body", ingress.MaxBodyDefault, "ingress request-body cap in bytes (413 beyond)"),
		metricsAddr: flag.String("metrics", ":9090", "Prometheus metrics listen address (empty to disable)"),
		qlog:        flag.Bool("qlog", false, "enable qlog tracing"),
		allow0RTT: flag.Bool("allow-0rtt", true,
			"accept 0-RTT early data on the QUIC listener (egress role); disable when the "+
				"segment cannot be trusted (early data is replayable)"),
		noEgress:  flag.Bool("no-egress", false, "disable the egress (QUIC listener) role"),
		noIngress: flag.Bool("no-ingress", false, "disable the ingress (HTTP listener) role"),
		genCerts:  flag.Bool("gen-certs", false, "generate dev mTLS certs into ./certs and exit"),

		noCluster:     flag.Bool("no-cluster", false, "disable the cluster control plane (pure tunnel mode)"),
		dbPath:        flag.String("db", "node.db", "cluster state database path (SQLite)"),
		discoveryPort: flag.Int("discovery-port", defaultDiscoveryPort, "UDP broadcast port for peer discovery"),
		userMachine: flag.Bool("user-machine", false,
			"announce this node as a user machine in NodeState (cluster role: user vs server)"),
		consoleAddr: flag.String("console", "127.0.0.1:8081",
			"web console listen address (cluster mode only; empty to disable)"),

		logLevel: flag.String("log-level", "info", "log level: debug|info|warn|error"),

		consoleUser: flag.String("console-user", "",
			"require HTTP Basic Auth with this username on the console (empty disables auth)"),
		consolePasswordFile: flag.String("console-password-file", "",
			"file whose first line is the console Basic Auth password (fallback: CONSOLE_PASSWORD env)"),
		consoleCert: flag.String("console-cert", "",
			"console TLS certificate (serve console over HTTPS; with -console-key)"),
		consoleKey: flag.String("console-key", "",
			"console TLS private key (serve console over HTTPS; with -console-cert)"),

		gateway: flag.Bool("gateway", false,
			"turn the egress role into an OpenAI-compatible gateway (translate /api/generate|chat to a provider)"),
		gatewayBaseURL: flag.String("gateway-base-url", "",
			"OpenAI-compatible provider base URL (gateway role; e.g. https://api.openai.com)"),
		gatewayModels: flag.String("gateway-models", "",
			"gateway model map, comma-separated ollama=provider pairs (e.g. gpt=gpt-4o,llama3.2:70b=llama3.1)"),
		gatewayAPIKeyFile: flag.String("gateway-api-key-file", "",
			"file whose first line is the provider API key (fallback: GATEWAY_API_KEY env)"),
	}
}

func main() {
	flags := registerFlags()

	flag.Parse()

	// One JSON pipeline to stdout; the stdlib logger is pointed at the same
	// handler as a backstop, so anything yet unconverted stays structured.
	logging.Init(logging.Config{Level: parseLogLevel(*flags.logLevel), AddSource: false})
	log.SetOutput(slog.NewLogLogger(slog.Default().Handler(), slog.LevelInfo).Writer())

	if *flags.genCerts {
		generateDevCerts()

		os.Exit(0)
	}

	if *flags.noEgress && *flags.noIngress {
		slog.Error("both -no-egress and -no-ingress are set: nothing to run")
		os.Exit(1)
	}

	rootCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	// Ordered shutdown: CloseALL runs steps backwards (metrics → console →
	// cluster loops → store); roles drain themselves off rootCtx and are
	// awaited before it.
	shutdownCloser := closer.New()

	roleErrCh := make(chan error, roleCount)

	// The gateway is a property of the egress role; resolve it once so both
	// the router and the egress behavior see the same setup.
	gatewayCfg := buildGatewaySetup(flags)

	runtime, egressControl, ingressCfg := startAux(rootCtx, shutdownCloser, flags, gatewayCfg)
	startedRoles := startRoles(
		rootCtx, flags, ingressCfg, egressControl, roleErrCh, runtime, gatewayCfg,
		defaultRoleRunner(),
	)

	code := shutdownOnSignal(rootCtx, stopSignals, shutdownCloser, roleErrCh, startedRoles)
	stopSignals()
	os.Exit(code)
}

// startAux boots metrics, the cluster control plane and the console,
// registering their ordered shutdown steps.
func startAux(
	rootCtx context.Context,
	shutdownCloser *closer.Closer,
	flags *nodeFlags,
	gatewayCfg gatewaySetup,
) (*cluster.Node, egress.ControlStreamHandler, ingress.Config) {
	if *flags.metricsAddr != "" {
		metricsCtx, cancelMetrics := context.WithCancel(rootCtx)

		shutdownCloser.Register(
			"metrics", metricsStopTimeout,
			startMetricsStopper(metricsCtx, *flags.metricsAddr, cancelMetrics),
		)
	}

	// The ingress role and the cluster control plane share one per-peer
	// QUIC connection cache.
	peerConns := newPeerConnCache(flags)

	if *flags.noCluster {
		return nil, nil, buildLegacyIngressConfig(flags, peerConns)
	}

	runtime := startClusterOrFatal(rootCtx, flags, peerConns, gatewayCfg.models)

	shutdownCloser.Register("cluster store", storeCloseTimeout, runtime.Stop)

	clusterCtx, cancelLoops := context.WithCancel(rootCtx)

	shutdownCloser.Register("cluster loops", loopsStopTimeout, func(ctx context.Context) error {
		cancelLoops()
		runtime.WaitLoops(ctx)
		runtime.CloseAll()

		return nil
	})

	runtime.ServeLoops(clusterCtx)

	consoleAuth, consoleCert, consoleKey := consoleSecurity(flags)

	// A console published past loopback with no credentials is a CSRF
	// exposure; refuse it like the other fatal console misconfigs.
	if *flags.consoleAddr != "" {
		err := console.ValidateBind(*flags.consoleAddr, consoleAuth)
		if err != nil {
			slog.Error("console bind rejected", "addr", *flags.consoleAddr, "error", err)

			os.Exit(1)
		}
	}

	stopConsole := startConsole(rootCtx, runtime, *flags.consoleAddr, consoleAuth, consoleCert, consoleKey)

	if stopConsole != nil {
		shutdownCloser.Register("console", consoleStopTimeout, stopConsole)
	}

	// Router mode: cluster decides remote vs local per request.
	return runtime, runtime.HandleIncoming, buildRouterIngressConfig(flags, runtime)
}

// newPeerConnCache loads the client mTLS once and builds the shared
// per-peer QUIC connection cache.
func newPeerConnCache(flags *nodeFlags) *quicx.ConnCache {
	clientTLS, err := mtls.LoadMTLSConfig("client", *flags.clientCert, *flags.clientKey, *flags.ca, *flags.serverName)
	if err != nil {
		slog.Error("load client mTLS config", "error", err)
		os.Exit(1)
	}

	peers := quicx.NewConnCache(clientTLS, *flags.qlog)

	peers.OnDial = func(fail bool) {
		result := metrics.ResultOK

		if fail {
			result = metrics.ResultFail
		}

		metrics.PeerDials.WithLabelValues(result).Inc()
	}

	peers.OnDrop = metrics.ConnDrops.Inc

	return peers
}

// consoleSecurity resolves the console auth + TLS options from flags: the
// password is read from -console-password-file or CONSOLE_PASSWORD, so the
// secret never sits in argv. Invalid combinations are fatal at startup.
func consoleSecurity(flags *nodeFlags) (*console.BasicAuthConfig, string, string) {
	if *flags.consoleCert == "" && *flags.consoleKey != "" || *flags.consoleCert != "" && *flags.consoleKey == "" {
		slog.Error("-console-cert and -console-key must be set together")
		os.Exit(1)
	}

	var auth *console.BasicAuthConfig

	if *flags.consoleUser != "" {
		password := readConsolePassword(*flags.consolePasswordFile)
		if password == "" {
			slog.Error("console basic auth is enabled but no password was provided " +
				"(set -console-password-file or CONSOLE_PASSWORD)")
			os.Exit(1)
		}

		auth = &console.BasicAuthConfig{Username: *flags.consoleUser, Password: password}
	}

	return auth, *flags.consoleCert, *flags.consoleKey
}

// readConsolePassword loads the password from a file (first line) or CONSOLE_PASSWORD.
func readConsolePassword(file string) string {
	if file != "" {
		data, err := os.ReadFile(file)
		if err != nil {
			slog.Error("read console password file", "file", file, "error", err)
			os.Exit(1)
		}

		first, _, _ := strings.Cut(string(data), "\n")

		return strings.TrimSuffix(first, "\r")
	}

	return os.Getenv("CONSOLE_PASSWORD")
}

// gatewaySetup is the configured gateway: the egress handler to branch to
// and the advertised model names the router should know about.
type gatewaySetup struct {
	handler *gateway.Handler
	models  []string
}

// errBadGatewayPairs marks a malformed -gateway-models value.
var errBadGatewayPairs = errors.New("gateway models: expected ollama=provider pair")

// buildGatewaySetup assembles the gateway when -gateway is set, fail-fast on
// a missing base URL or key.
func buildGatewaySetup(flags *nodeFlags) gatewaySetup {
	if !*flags.gateway {
		return gatewaySetup{} //nolint:exhaustruct_v5 // gateway off, both fields zero
	}

	models, err := parseGatewayModels(*flags.gatewayModels)
	if err != nil {
		slog.Error("parse -gateway-models", "value", *flags.gatewayModels, "error", err)

		os.Exit(1)
	}

	cfg, err := gateway.NewConfig(*flags.gatewayBaseURL, *flags.gatewayAPIKeyFile, models)
	if err != nil {
		slog.Error("load gateway config", "error", err)

		os.Exit(1)
	}

	if cfg.BaseURL == "" {
		slog.Error("-gateway requires -gateway-base-url")

		os.Exit(1)
	}

	handler, err := gateway.New(cfg)
	if err != nil {
		slog.Error("build gateway handler", "error", err)

		os.Exit(1)
	}

	return gatewaySetup{handler: handler, models: gatewayModelNames(models)}
}

// parseGatewayModels parses "a=p,b=q" gateway model pairs into an
// ollama-name -> provider-model map. The pair separator is '=' (not ':')
// because Ollama model names carry a ':tag' that would make ':' ambiguous.
func parseGatewayModels(value string) (map[string]string, error) {
	models := map[string]string{}

	if strings.TrimSpace(value) == "" {
		return models, nil
	}

	for pair := range strings.SplitSeq(value, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}

		ollama, provider, found := strings.Cut(pair, "=")
		if !found || strings.TrimSpace(ollama) == "" || strings.TrimSpace(provider) == "" {
			return nil, errBadGatewayPairs
		}

		models[strings.TrimSpace(ollama)] = strings.TrimSpace(provider)
	}

	return models, nil
}

func gatewayModelNames(models map[string]string) []string {
	if len(models) == 0 {
		return nil
	}

	names := make([]string, 0, len(models))

	for name := range models {
		names = append(names, name)
	}

	sort.Strings(names)

	return names
}

// roleRunner holds the two role entrypoints so startRoles can substitute fakes.
type roleRunner struct {
	egress  func(ctx context.Context, cfg egress.Config) error
	ingress func(ctx context.Context, cfg ingress.Config) error
}

func defaultRoleRunner() roleRunner {
	return roleRunner{egress: egress.Run, ingress: ingress.Run}
}

// startRoles launches the enabled transport roles; each reports its exit
// on roleErrCh. Returns how many were started.
func startRoles(
	rootCtx context.Context,
	flags *nodeFlags,
	ingressCfg ingress.Config,
	egressControl egress.ControlStreamHandler,
	roleErrCh chan<- error,
	runtime *cluster.Node,
	gatewayCfg gatewaySetup,
	runner roleRunner,
) int {
	started := 0

	if !*flags.noEgress {
		startEgressRole(rootCtx, flags, egressControl, runtime, gatewayCfg.handler, roleErrCh, runner.egress)

		started++
	}

	if !*flags.noIngress {
		startIngressRole(rootCtx, ingressCfg, roleErrCh, runner.ingress)

		started++
	}

	return started
}

// startEgressRole launches the QUIC egress role.
func startEgressRole(
	rootCtx context.Context,
	flags *nodeFlags,
	control egress.ControlStreamHandler,
	runtime *cluster.Node,
	gatewayCfg *gateway.Handler,
	roleErrCh chan<- error,
	run func(ctx context.Context, cfg egress.Config) error,
) {
	var attach func(*egress.Server)

	if runtime != nil {
		attach = func(s *egress.Server) {
			runtime.AttachTunnelLoad(s)
		}
	}

	go func() {
		roleErrCh <- run(rootCtx, egress.Config{
			ListenAddr:  *flags.listen,
			OllamaURL:   *flags.ollamaURL,
			CertFile:    *flags.serverCert,
			KeyFile:     *flags.serverKey,
			CAFile:      *flags.ca,
			Allow0RTT:   *flags.allow0RTT,
			EnableQlog:  *flags.qlog,
			MetricsAddr: "",
			Control:     control,
			Attach:      attach,
			Gateway:     gatewayCfg,
		})
	}()
}

// startIngressRole launches the HTTP ingress role.
func startIngressRole(
	rootCtx context.Context,
	cfg ingress.Config,
	roleErrCh chan<- error,
	run func(ctx context.Context, cfg ingress.Config) error,
) {
	go func() {
		roleErrCh <- run(rootCtx, cfg)
	}()
}

// shutdownOnSignal blocks until a signal arrives or the first role ends,
// then winds everything down. Returns the process exit code.
func shutdownOnSignal(
	rootCtx context.Context,
	stopSignals context.CancelFunc,
	shutdownCloser *closer.Closer,
	roleErrCh <-chan error,
	startedRoles int,
) int {
	var roleErr error

	select {
	case <-rootCtx.Done():
	case err := <-roleErrCh:
		roleErr = err

		slog.Error("node: role ended on its own", "error", err)
	}

	// Cancels rootCtx for the remaining roles and restores default signal handling.
	stopSignals()

	deadline := time.After(roleDrainBudget)

collect:
	for range startedRoles {
		select {
		case err := <-roleErrCh:
			if roleErr == nil {
				roleErr = err
			}
		case <-deadline:
			slog.Warn("node: role drain budget exceeded", "budget", roleDrainBudget.String())

			break collect
		}
	}

	// rootCtx is already canceled here; the closer needs a fresh budget.
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(rootCtx), shutdownBudget)
	defer cancel()

	closeAllErr := shutdownCloser.CloseALL(shutdownCtx)
	if closeAllErr != nil {
		slog.Error("node: shutdown", "error", closeAllErr)

		if roleErr == nil {
			roleErr = closeAllErr
		}
	}

	if roleErr != nil {
		return 1
	}

	slog.Info("node: shutdown complete")

	return 0
}

// parseLogLevel maps a -log-level value to slog.Level; unknown values
// fall back to Info.
func parseLogLevel(name string) slog.Level {
	switch strings.ToLower(name) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// listenPort extracts the numeric port from a host:port address.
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

// startClusterOrFatal boots the control plane or terminates the node.
func startClusterOrFatal(
	ctx context.Context,
	flags *nodeFlags,
	peerConns *quicx.ConnCache,
	gatewayModels []string,
) *cluster.Node {
	port, err := listenPort(*flags.listen)
	if err != nil {
		slog.Error("parse QUIC listen address", "address", *flags.listen, "error", err)

		os.Exit(1)
	}

	node, err := cluster.Start(ctx, cluster.Config{
		DBPath:        *flags.dbPath,
		QUICPort:      port,
		BroadcastPort: *flags.discoveryPort,
		OllamaURL:     *flags.ollamaURL,
		UserMachine:   *flags.userMachine,
		ClientCert:    *flags.clientCert,
		ClientKey:     *flags.clientKey,
		CA:            *flags.ca,
		ConnCache:     peerConns,
		EnableQlog:    *flags.qlog,
		LocalIP:       nil, // default hostid.PreferredLocalIP
		GatewayModels: gatewayModels,
	})
	if err != nil {
		slog.Error("start cluster", "error", err)

		os.Exit(1)
	}

	return node
}

func generateDevCerts() {
	paths, err := mtls.GenerateDevCerts("certs")
	if err != nil {
		slog.Error("generate dev certs", "error", err)
		os.Exit(1)
	}

	slog.Info("generated dev certs",
		"ca", paths.CA,
		"server_cert", paths.ServerCert,
		"server_key", paths.ServerKey,
		"client_cert", paths.ClientCert,
		"client_key", paths.ClientKey)
}

// startMetricsStopper serves /metrics until ctx is canceled; the returned
// stopper cancels and awaits the drained server.
func startMetricsStopper(ctx context.Context, addr string, cancel context.CancelFunc) func(context.Context) error {
	served := make(chan struct{})

	go func() {
		defer close(served)

		serveErr := metrics.Serve(ctx, addr)
		if serveErr != nil {
			slog.Warn("metrics server", "error", serveErr)
		}
	}()

	return func(stopCtx context.Context) error {
		cancel()

		select {
		case <-served:
			return nil
		case <-stopCtx.Done():
			return errMetricsStopTimeout
		}
	}
}

// errMetricsStopTimeout is returned when /metrics does not drain in time.
var errMetricsStopTimeout = errors.New("metrics did not stop in time")

// buildLegacyIngressConfig keeps pure tunnel mode: every request goes to the
// single configured egress.
func buildLegacyIngressConfig(flags *nodeFlags, peerConns *quicx.ConnCache) ingress.Config {
	return ingress.Config{
		HTTPListen:      *flags.httpListen,
		EgressAddr:      *flags.egressAddr,
		LocalOllamaURL:  "",
		SelfID:          nil,
		SelfModels:      nil,
		Peers:           nil,
		RoutingTable:    nil,
		ObservePeerLoad: nil,
		RecordEvent:     nil,
		CertFile:        *flags.clientCert,
		KeyFile:         *flags.clientKey,
		CAFile:          *flags.ca,
		ServerName:      *flags.serverName,
		MaxBody:         *flags.maxBody,
		EnableQlog:      *flags.qlog,
		MetricsAddr:     "",
		PeerConns:       peerConns,
	}
}

// buildRouterIngressConfig enables per-request routing between cluster peers
// and the local Ollama.
func buildRouterIngressConfig(flags *nodeFlags, runtime *cluster.Node) ingress.Config {
	return ingress.Config{
		HTTPListen:      *flags.httpListen,
		EgressAddr:      "",
		LocalOllamaURL:  *flags.ollamaURL,
		SelfID:          runtime.SelfID,
		SelfModels:      runtime.SelfModels,
		Peers:           runtime.AlivePeers,
		RoutingTable:    runtime.RoutingTable,
		ObservePeerLoad: runtime.ObservePeerLoad,
		RecordEvent:     runtime.RecordEvent,
		CertFile:        *flags.clientCert,
		KeyFile:         *flags.clientKey,
		CAFile:          *flags.ca,
		ServerName:      *flags.serverName,
		MaxBody:         *flags.maxBody,
		EnableQlog:      *flags.qlog,
		MetricsAddr:     "",
		PeerConns:       runtime.Peers(),
	}
}
