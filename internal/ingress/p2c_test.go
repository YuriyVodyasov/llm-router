package ingress

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
)

// TestEnsureModelReplacesFinishedFlight is the P2-C regression.
//
// ensureModel used to publish a failed pull by closing flight.done first and
// removing the flight from pullFlights afterwards. A request that looked up the
// same key between the two steps joined the *finished* flight, received its
// cached error and skipped its own pull entirely — even though the model may
// have become available by then. The flight must never outlive its outcome: a
// finished flight is not reused, it is replaced by a live one.
func TestEnsureModelReplacesFinishedFlight(t *testing.T) {
	upstream, counts := newLazyOllama(t, 0)

	srv := routerServer(t, upstream.URL, func() []membership.Peer { return nil })

	// The exact state the pre-fix window left behind: a finished flight, still
	// registered, carrying the previous attempt's error.
	key := pullTargetLocal + "\x00" + "llama3.2"

	finished := &pullFlight{done: make(chan struct{}), err: errors.New("earlier pull failed")}
	close(finished.done)

	srv.pullFlights = map[string]*pullFlight{key: finished}

	err := srv.ensureModel(t.Context(), pullTargetLocal, "llama3.2")

	require.NoError(t, err, "a finished flight must not hand its stale error to a new caller")
	assert.EqualValues(t, 1, counts.pulls.Load(),
		"the caller must run its own pull instead of reusing the finished flight")
	assert.NotSame(t, finished, srv.pullFlights[key], "the finished flight must not stay registered")
	assert.NotContains(t, srv.pullFlights, key, "the caller's own flight is removed once it is published")
}
