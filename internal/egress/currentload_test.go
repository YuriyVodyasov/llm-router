package egress

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestCurrentLoadReflectsInflight: the exported load snapshot mirrors live
// request accounting, saturating at 100%.
func TestCurrentLoadReflectsInflight(t *testing.T) {
	srv := &Server{inflight: atomic.Int64{}}

	idle := srv.CurrentLoad()
	assert.Zero(t, idle.Inflight)
	assert.Zero(t, idle.Percent)
	assert.Zero(t, idle.Queue, "no admission queue is tracked; zero is truthful")

	srv.inflight.Store(4) // half of saturatingInflight=8

	busy := srv.CurrentLoad()
	assert.EqualValues(t, 4, busy.Inflight)
	assert.EqualValues(t, 50, busy.Percent)

	srv.inflight.Store(99)

	saturated := srv.CurrentLoad()
	assert.EqualValues(t, 99, saturated.Inflight)
	assert.EqualValues(t, 100, saturated.Percent)
}
