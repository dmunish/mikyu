package metrics

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestTableIsConsistent: every row has a unique key and family name, a help text, and a name its type permits.
func TestTableIsConsistent(t *testing.T) {
	names := map[string]bool{}
	families := map[string]bool{}
	for _, d := range Table {
		assert.False(t, names[d.Name], "duplicate row %s", d.Name)
		assert.False(t, families[d.PromName()], "two rows render as %s", d.PromName())
		names[d.Name], families[d.PromName()] = true, true

		assert.NotEmpty(t, d.Help, "row %s has no help", d.Name)
		assert.True(t, strings.HasSuffix(d.Help, "."), "help for %s is not a sentence", d.Name)
		assert.Equal(t, d.Type == TypeHistogram, d.Unit == UnitSeconds, "only histograms measure seconds: %s", d.Name)
		assert.False(t, strings.HasSuffix(d.Name, "_total"), "the exposition adds _total: %s", d.Name)
		if len(d.Labels) > 0 {
			assert.Equal(t, OwnerServer, d.Owner, "a queue row is labeled by queue alone: %s", d.Name)
		}
		if d.Debug {
			assert.NotEqual(t, OwnerServer, d.Owner, "server rows are all exported: %s", d.Name)
		}
	}
}

// TestLookupStripsLabels: a labeled key resolves to its row.
func TestLookupStripsLabels(t *testing.T) {
	d, ok := Lookup(Labeled(ServerOpErrors, "append", "queue_not_found"))
	assert.True(t, ok)
	assert.Equal(t, []string{"op", "code"}, d.Labels)
	_, ok = Lookup("not_a_metric")
	assert.False(t, ok)
}

// TestOwnerHas: kind rows stay on their kind, and no queue carries a server row.
func TestOwnerHas(t *testing.T) {
	assert.True(t, OwnerQueue.Has("log"))
	assert.True(t, OwnerQueue.Has("task"))
	assert.False(t, OwnerQueue.Has("internal"))
	assert.False(t, OwnerLog.Has("task"))
	assert.False(t, OwnerTask.Has("log"))
	assert.False(t, OwnerServer.Has("log"))
}
