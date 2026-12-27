package units

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestUnits(t *testing.T) {
	assert.Equal(t, 1024*1024, BytesPerMB, "1024-based MiB divisor")
	assert.Equal(t, 100, MaxPercent, "0..100 ceiling")
}
