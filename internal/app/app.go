package app

import (
	"context"
	"errors"
	"flag"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/egress"
	"github.com/YuriyVodyasov/llm-router/internal/ingress"
	"github.com/YuriyVodyasov/llm-router/internal/logging"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/pkg/closer"
)

// Both roles may fail independently; the channel buffers one error per role.
const (
	roleCount = 2

	// roleDrainBudget caps waiting for roles to return after shutdown starts;
	// each role drains internally within its own (smaller) timeouts.
	roleDrainBudget = 15 * time.Second

	// shutdownBudget bounds the whole ordered CloseALL pass.
	shutdownBudget = 20 * time.Second

	storeCloseTimeout  = 5 * time.Second
	loopsStopTimeout   = 5 * time.Second
	consoleStopTimeout = 8 * time.Second
	metricsStopTimeout = 3 * time.Second
)

// App is the composition root: it owns the flags, the lazy diContainer, the
// ordered-shutdown closer and the role runners. New wires everything once;
// Run owns the lifecycle.
type App struct {
	flags          *nodeFlags
	di             *diContainer
	shutdownCloser *closer.Closer
	roleRunner     roleRunner
}

// New registers and parses flags, inits logging and wires the app. The
// caller (main) owns the exit code via Run.
func New() *App {
	flags := registerFlags()

	flag.Parse()

	// The composition root owns logging: one JSON pipeline to stdout, active
	// before any startup branch fails. The stdlib logger is pointed at the
	// same JSON handler as a backstop, so unconverted output stays structured.
	logging.Init(logging.Config{Level: logging.ParseLevel(*flags.logLevel), AddSource: false})
	log.SetOutput(slog.NewLogLogger(slog.Default().Handler(), slog.LevelInfo).Writer())

	return &App{
		flags:          flags,
		di:             newDIContainer(flags),
		shutdownCloser: closer.New(),
		roleRunner:     defaultRoleRunner(),
	}
}

// Run executes the whole node lifecycle and returns the process exit code:
// 0 on a clean signal path, 1 when a role failed or the node misconfigured.
func (a *App) Run() int {
	if *a.flags.genCerts {
		generateDevCerts()

		return 0
	}

	if *a.flags.noEgress && *a.flags.noIngress {
		slog.Error("both -no-egress and -no-ingress are set: nothing to run")

		return 1
	}

	rootCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	err := a.registerShutdownSteps(rootCtx)
	if err != nil {
		slog.Error("node: startup", "error", err)
		a.drainShutdown(rootCtx)

		return 1
	}

	ingressCfg, egressCfg, err := a.roleConfigs(rootCtx)
	if err != nil {
		slog.Error("node: startup", "error", err)
		a.drainShutdown(rootCtx)

		return 1
	}

	roleErrCh := make(chan error, roleCount)

	startedRoles := startRoles(rootCtx, a.flags, ingressCfg, egressCfg, roleErrCh, a.roleRunner)

	code := shutdownOnSignal(rootCtx, stopSignals, a.shutdownCloser, roleErrCh, startedRoles)
	stopSignals()

	return code
}

// registerShutdownSteps wires the ordered-shutdown closer: metrics, cluster
// store/loops and console, in startup order (CloseALL reverses it). Transport
// roles drain themselves off rootCtx and are awaited by shutdownOnSignal.
// A getter that fails is returned to the caller (Run), which drains what was
// registered and exits — the getters never os.Exit, so a fatal error after the
// cluster is running cannot skip CloseALL.
func (a *App) registerShutdownSteps(rootCtx context.Context) error {
	// Metrics is only started when -metrics is set; the stopper is nil otherwise.
	metricsStopper := a.di.metricsStopper(rootCtx)
	if metricsStopper != nil {
		a.shutdownCloser.Register("metrics", metricsStopTimeout, metricsStopper)
	}

	// The cluster control plane is only built in router mode; legacy mode
	// never constructs it (and neither the console nor the loops exist).
	clusterNode, err := a.di.cluster(rootCtx)
	if err != nil && !errors.Is(err, errLegacyMode) {
		return err
	}

	if clusterNode != nil {
		a.shutdownCloser.Register("cluster store", storeCloseTimeout, clusterNode.Stop)

		clusterCtx, cancelLoops := context.WithCancel(rootCtx)

		a.shutdownCloser.Register("cluster loops", loopsStopTimeout, func(ctx context.Context) error {
			cancelLoops()
			clusterNode.WaitLoops(ctx)
			clusterNode.CloseAll()

			return nil
		})

		clusterNode.ServeLoops(clusterCtx)
	}

	consoleStopper, err := a.di.consoleStopper(rootCtx)
	if err != nil && !errors.Is(err, errLegacyMode) {
		return err
	}

	if consoleStopper != nil {
		a.shutdownCloser.Register("console", consoleStopTimeout, consoleStopper)
	}

	return nil
}

// drainShutdown winds down everything registered so far on a fatal startup
// error: metrics, cluster store/loops and console are closed in reverse order
// with a bounded budget. It uses a fresh, canceled-proof context (the root
// context is still live here), matching the shutdown path's pattern.
func (a *App) drainShutdown(rootCtx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(rootCtx), shutdownBudget)
	defer cancel()

	err := a.shutdownCloser.CloseALL(ctx)
	if err != nil {
		slog.Error("node: shutdown", "error", err)
	}
}

// roleConfigs builds the configs of the enabled roles only: an unused role
// never pulls its config (and the cluster/gateway behind it) into existence.
func (a *App) roleConfigs(rootCtx context.Context) (ingress.Config, egress.Config, error) {
	var ingressCfg ingress.Config

	var egressCfg egress.Config

	if !*a.flags.noIngress {
		cfg, err := a.di.ingressConfig(rootCtx)
		if err != nil {
			return ingress.Config{}, egress.Config{}, err
		}

		ingressCfg = cfg
	}

	if !*a.flags.noEgress {
		cfg, err := a.di.egressConfig(rootCtx)
		if err != nil {
			return ingress.Config{}, egress.Config{}, err
		}

		egressCfg = cfg
	}

	return ingressCfg, egressCfg, nil
}

// startRoles launches the enabled transport roles; each reports its exit on
// roleErrCh. Returns how many were started.
func startRoles(
	rootCtx context.Context,
	flags *nodeFlags,
	ingressCfg ingress.Config,
	egressCfg egress.Config,
	roleErrCh chan<- error,
	runner roleRunner,
) int {
	started := 0

	if !*flags.noEgress {
		startEgressRole(rootCtx, egressCfg, roleErrCh, runner.egress)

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
	cfg egress.Config,
	roleErrCh chan<- error,
	run func(ctx context.Context, cfg egress.Config) error,
) {
	go func() {
		roleErrCh <- run(rootCtx, cfg)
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

// shutdownOnSignal blocks until a signal arrives or the first role ends (a
// role that returns on its own means the node is broken), then winds everything
// down in reverse-startup order. Returns the process exit code.
func shutdownOnSignal(
	rootCtx context.Context,
	stopSignals context.CancelFunc,
	shutdownCloser *closer.Closer,
	roleErrCh <-chan error,
	startedRoles int,
) int {
	var roleErr error

	select {
	case <-rootCtx.Done(): // signal-driven shutdown
	case err := <-roleErrCh:
		roleErr = err

		slog.Error("node: role ended on its own", "error", err)
	}

	// Cancels rootCtx for the remaining roles and restores default signal
	// handling (a second Ctrl-C kills us outright).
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

	// rootCtx is already canceled on this path; the closer needs a fresh
	// budget to drain console, loops and the store.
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

// generateDevCerts writes the dev mTLS pair into ./certs or exits fatally.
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

// roleRunner holds the two role entrypoints so startRoles (and its tests)
// can substitute fakes; defaultRoleRunner wires the real egress/ingress Run.
type roleRunner struct {
	egress  func(ctx context.Context, cfg egress.Config) error
	ingress func(ctx context.Context, cfg ingress.Config) error
}

func defaultRoleRunner() roleRunner {
	return roleRunner{egress: egress.Run, ingress: ingress.Run}
}
