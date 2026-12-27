// Package tags answers /api/tags with the cluster-wide model list (self +
// synced peers), cached for a short TTL. It is the single owner of the
// aggregation payload shape and of the cache lifecycle; the ingress role
// wires a Cache only in router mode (legacy mode proxies /api/tags to the
// egress, so no cache exists there).
package tags

import (
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// DefaultTTL bounds how long the aggregated /api/tags body stays warm.
const DefaultTTL = 2 * time.Second

// Source provides the self model registry and the synced peers. nil-safe
// implementations are treated as empty (legacy mode has neither).
type Source interface {
	SelfModels() []tunnelfb.ModelEntry
	Peers() []membership.Peer
}

// entry is one model in the /api/tags payload.
type entry struct {
	Name  string `json:"name"`
	Model string `json:"model"`
	Size  uint64 `json:"size"`
}

// Cache serves the aggregated tags body with a TTL. It is safe for
// concurrent use.
type Cache struct {
	source  Source
	ttl     time.Duration
	mu      sync.Mutex
	body    []byte
	expires time.Time
}

// New builds a Cache over source; ttl bounds how long a built body is served.
func New(source Source, ttl time.Duration) *Cache {
	return &Cache{
		source:  source,
		ttl:     ttl,
		mu:      sync.Mutex{},
		body:    nil,
		expires: time.Time{},
	}
}

// Body returns the cached aggregated tags body. ok is false when the source
// could not be marshaled (the caller should answer 502).
func (c *Cache) Body() ([]byte, bool) {
	c.mu.Lock()

	if c.body != nil && time.Now().Before(c.expires) {
		body := c.body

		c.mu.Unlock()

		return body, true
	}

	c.mu.Unlock()

	var self []tunnelfb.ModelEntry
	if c.source != nil {
		self = c.source.SelfModels()
	}

	var peers []membership.Peer
	if c.source != nil {
		peers = c.source.Peers()
	}

	payload := struct {
		Models []entry `json:"models"`
	}{Models: toEntries(router.AggregateModels(self, peers))}

	body, err := json.Marshal(payload)
	if err != nil {
		slog.Warn("tags: marshal", "error", err)

		return nil, false
	}

	c.mu.Lock()
	c.body = body
	c.expires = time.Now().Add(c.ttl)
	c.mu.Unlock()

	return body, true
}

func toEntries(models []tunnelfb.ModelEntry) []entry {
	out := make([]entry, 0, len(models))

	for _, m := range models {
		out = append(out, entry{Name: m.Name, Model: m.Name, Size: m.Size})
	}

	return out
}
