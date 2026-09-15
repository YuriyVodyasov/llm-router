package cluster

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/store"
)

// identityRotateCooldown throttles twin-recovery rotations so two clones
// cannot ping-pong the cluster into endless churn.
const identityRotateCooldown = 10 * time.Minute

// rotationConfig wires twin-recovery bookkeeping to the runtime seams that
// apply the rotated identity and re-announce it.
type rotationConfig struct {
	db          *store.Store
	hostname    string
	fingerprint string

	// applyRotated installs a freshly rotated id on the runtime (self-id,
	// membership table, generation bump).
	applyRotated func(newID string)

	// restartDiscovery re-launches discovery announcing the new id; owned by
	// the plane, called after the rotation is persisted.
	restartDiscovery func()
}

// rotation owns runtime twin recovery: collision bookkeeping (mutex, cooldown
// clock, last report) around the fixed decision sequence on injected seams.
type rotation struct {
	cfg rotationConfig

	mu         sync.Mutex
	lastRotate time.Time

	// last is the last collision report (test visibility).
	last atomic.Value // string
}

func newRotation(cfg rotationConfig) *rotation {
	return &rotation{
		cfg:        cfg,
		mu:         sync.Mutex{},
		lastRotate: time.Time{},
		last:       atomic.Value{},
	}
}

// onSelfCollision reacts to an identity twin: a metric per sighting, plus a
// CRITICAL log and a cooldown-bounded id rotation so the operator is not
// spammed on every sync exchange.
func (r *rotation) onSelfCollision(detail string) {
	r.last.Store(detail)

	metrics.IdentityConflicts.Inc()

	r.mu.Lock()
	defer r.mu.Unlock()

	if time.Since(r.lastRotate) < identityRotateCooldown {
		return
	}

	slog.Warn("cluster: IDENTITY CONFLICT", "detail", detail)

	rotated, err := r.cfg.db.RotateIdentity(context.Background(), r.cfg.hostname, r.cfg.fingerprint)
	if err != nil {
		slog.Error("cluster: identity rotation failed", "error", err)

		return
	}

	r.lastRotate = time.Now()
	r.cfg.applyRotated(rotated.ID)

	slog.Warn("cluster: node id rotated", "new_id", rotated.ID)

	r.cfg.restartDiscovery()
}
