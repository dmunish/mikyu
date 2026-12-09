package protocol

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestEveryErrorCodeHasAName: metrics label errors by name, so no assigned code may fall back to hex.
func TestEveryErrorCodeHasAName(t *testing.T) {
	seen := make(map[string]byte)
	for code := range 256 {
		name := ErrCodeName(byte(code))
		if _, assigned := errCodeNames[byte(code)]; !assigned {
			assert.Equal(t, "0x", name[:2], "unassigned code %#x renders as hex", code)
			continue
		}
		prev, dup := seen[name]
		assert.False(t, dup, "codes %#x and %#x share the name %q", prev, code, name)
		seen[name] = byte(code)
	}
	assert.Equal(t, "queue_not_found", ErrCodeName(ErrCodeQueueNotFound))
	assert.Equal(t, "0xee", ErrCodeName(0xEE))
}
