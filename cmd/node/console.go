package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/YuriyVodyasov/llm-router/internal/cluster"
	"github.com/YuriyVodyasov/llm-router/internal/console"
	"github.com/YuriyVodyasov/llm-router/internal/router"
)

// startConsole launches the web console on addr (empty disables it), wiring
// its shutdown into the closer. Returns nil when disabled.
func startConsole(
	parent context.Context,
	node *cluster.Node,
	addr string,
	auth *console.BasicAuthConfig,
	certFile, keyFile string,
) func(context.Context) error {
	if addr == "" {
		return nil
	}

	consoleCtx, cancelConsole := context.WithCancel(parent)

	cfg := consoleConfig(parent, node, addr, auth, certFile, keyFile)

	served := make(chan struct{})

	go func() {
		defer close(served)

		serveErr := console.Serve(consoleCtx, cfg)
		if serveErr != nil {
			slog.Warn("console server", "error", serveErr)
		}
	}()

	return func(stopCtx context.Context) error {
		cancelConsole()

		select {
		case <-served:
			return nil
		case <-stopCtx.Done():
			return errConsoleStopTimeout
		}
	}
}

// consoleConfig wires the console handler to the node's views and the
// cluster settings manager.
func consoleConfig(
	root context.Context,
	node *cluster.Node,
	addr string,
	auth *console.BasicAuthConfig,
	certFile, keyFile string,
) console.Config {
	return console.Config{
		Addr:      addr,
		CertFile:  certFile,
		KeyFile:   keyFile,
		BasicAuth: auth,
		DB:        node.DB(),
		Table:     node.Table(),
		Self:      node.CurrentState,
		SelfAddr:  node.SelfAddr,
		Models:    node.SelfModels,
		Occupied:  node.OccupiedStatus,
		SetOccupied: func(isOccupied bool) error {
			return node.SetOccupied(root, isOccupied)
		},
		Shared: node.Shared,
		SetShare: func(shared bool) error {
			return node.SetShare(root, shared)
		},
		SetSetting: func(key, value string) error {
			return node.SetSetting(root, key, value)
		},
		RoutingRules: node.RoutingRules,
		SetRoutingRules: func(rules []router.RoutingRule) error {
			return node.SetRoutingTable(root, rules)
		},
	}
}

// errConsoleStopTimeout is returned when the console does not drain in time.
var errConsoleStopTimeout = errors.New("console did not stop in time")
