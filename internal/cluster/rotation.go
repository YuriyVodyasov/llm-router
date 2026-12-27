package cluster

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/metrics"
	"github.com/YuriyVodyasov/llm-router/internal/store"
)

// identityRotateCooldown throttles twin-recovery rotations so two clones
// cannot ping-pong the cluster into endless churn; one rotation per window
// always converges.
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

// rotation owns runtime twin recovery: the cooldown bookkeeping around the
// fixed decision sequence, which itself runs on the injected seams.
type rotation struct {
	cfg rotationConfig

	mu         sync.Mutex
	lastRotate time.Time
}

func newRotation(cfg rotationConfig) *rotation {
	return &rotation{
		cfg:        cfg,
		mu:         sync.Mutex{},
		lastRotate: time.Time{},
	}
}

// rotationBudget bounds the rotation write on the control-stream path — the
// caller's ctx is the exchange's context, and the DB is the only blocking
// resource in it.
const rotationBudget = 5 * time.Second

// onSelfCollision reacts to a detected identity twin: a metric bump per
// sighting, and a CRITICAL log plus a runtime id rotation bounded by a
// cooldown so the operator is not spammed on every sync exchange while
// rotation is throttled.
//
// The cooldown is claimed before the write and released on failure: holding
// r.mu across the DB write would block every other sighting for the whole
// budget, while releasing the claim on a transient failure lets the next
// sighting retry.
func (r *rotation) onSelfCollision(ctx context.Context, detail string) {
	metrics.IdentityConflicts.Inc()

	r.mu.Lock()

	if time.Since(r.lastRotate) < identityRotateCooldown {
		r.mu.Unlock()

		return
	}

	r.lastRotate = time.Now() // claim the slot before the write
	r.mu.Unlock()

	slog.Warn("cluster: IDENTITY CONFLICT", "detail", detail)

	ctx, cancel := context.WithTimeout(ctx, rotationBudget)
	defer cancel()

	rotated, err := r.cfg.db.RotateIdentity(ctx, r.cfg.hostname, r.cfg.fingerprint)
	if err != nil {
		// Release the claim: a transient failure must not silence retries
		// for the whole cooldown window.
		r.mu.Lock()
		r.lastRotate = time.Time{}
		r.mu.Unlock()

		slog.Error("cluster: identity rotation failed", "error", err)

		return
	}

	r.cfg.applyRotated(rotated.ID)

	slog.Warn("cluster: node id rotated", "new_id", rotated.ID)

	r.cfg.restartDiscovery()
}
