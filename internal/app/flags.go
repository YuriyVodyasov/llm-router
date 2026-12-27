// Package app is the composition root of the node: it wires flags, logging,
// the cluster control plane, the transport roles and the ordered shutdown.
// cmd/node/main.go is a thin shell around app.Run; the DI-3 target shape
// (lazy diContainer, see ADR-001) lives in this package.
package app

import (
	"flag"

	"github.com/YuriyVodyasov/llm-router/internal/ingress"
)

// defaultDiscoveryPort is the UDP fallback port shared by cluster nodes.
const defaultDiscoveryPort = 44330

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
