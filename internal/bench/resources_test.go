package bench

import (
	"testing"
	"time"

	"github.com/dmunish/mikyu"
	"github.com/dmunish/mikyu/internal/bench/result"
	"github.com/dmunish/mikyu/internal/metrics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// at is a fixed instant the fabricated readings count from.
var at = time.Unix(1_000, 0)

// reading fabricates a usage dt after at; a negative clientCPU leaves the client out.
func reading(dt time.Duration, brokerCPU, brokerGC float64, mem int64, clientCPU float64) usage {
	u := usage{valid: true, brokerAt: at.Add(dt), brokerCPU: brokerCPU, brokerGC: brokerGC, brokerMem: mem, brokerPeakRSS: 4 * mem}
	if clientCPU >= 0 {
		u.clientAt, u.clientCPU, u.clientPeakRSS = at.Add(dt), clientCPU, 1<<20
	}
	return u
}

func TestReadUsage(t *testing.T) {
	var snap mikyu.Metrics
	snap.Timestamp = at
	snap.Process = metrics.ProcessView{CPUSecondsUser: 1.5, CPUSecondsSys: 0.5, PeakRSSBytes: 9 << 20}
	snap.GC.CPUSeconds = 0.25
	snap.Runtime.Heap.Sys, snap.Runtime.Heap.Released = 100<<20, 30<<20

	embedded := readUsage(snap, false)
	assert.True(t, embedded.valid)
	assert.Equal(t, 2.0, embedded.brokerCPU, "user plus system")
	assert.Equal(t, 0.25, embedded.brokerGC)
	assert.Equal(t, int64(70<<20), embedded.brokerMem, "what the runtime holds, less what it returned to the OS")
	assert.Equal(t, int64(9<<20), embedded.brokerPeakRSS)
	assert.False(t, embedded.hasClient(), "the bench is the broker")

	separate := readUsage(snap, true)
	assert.True(t, separate.hasClient())
	assert.Positive(t, separate.clientCPU)
}

func TestSampleResources(t *testing.T) {
	prev := reading(0, 10, 1, 64<<20, 3)
	cur := reading(time.Second, 12, 1.5, 80<<20, 3.5)
	row := result.NewRow(1, "measure")
	sampleResources(&row, prev, cur)

	get := func(c result.Column) float64 {
		t.Helper()
		v, ok := row.Get(c)
		require.True(t, ok, c.Spec().Key)
		return v
	}
	assert.Equal(t, 2.0, get(result.ColBrokerCPU), "2 CPU-seconds over 1 s is two cores")
	assert.Equal(t, 0.5, get(result.ColBrokerGCCPU))
	assert.Equal(t, float64(80<<20), get(result.ColBrokerMem))
	assert.Equal(t, 0.5, get(result.ColClientCPU))
}

func TestSampleResourcesLeavesRatesAbsentWithoutAnInterval(t *testing.T) {
	cur := reading(time.Second, 12, 1.5, 80<<20, -1)
	first := result.NewRow(1, "measure")
	sampleResources(&first, usage{}, cur)
	for _, c := range []result.Column{result.ColBrokerCPU, result.ColBrokerGCCPU, result.ColClientCPU} {
		_, ok := first.Get(c)
		assert.False(t, ok, "%s needs a previous reading", c.Spec().Key)
	}
	_, ok := first.Get(result.ColBrokerMem)
	assert.True(t, ok, "memory is a gauge and needs no baseline")

	same := result.NewRow(2, "measure")
	sampleResources(&same, cur, cur)
	_, ok = same.Get(result.ColBrokerCPU)
	assert.False(t, ok, "no elapsed time is no reading, not zero")

	embedded := result.NewRow(3, "measure")
	sampleResources(&embedded, reading(0, 10, 1, 1, -1), cur)
	_, ok = embedded.Get(result.ColClientCPU)
	assert.False(t, ok, "no client column when the bench is the broker")
}

func TestResourceMeterSummarizesTheWindowOnly(t *testing.T) {
	var m resourceMeter
	m.begin(reading(0, 0, 0, 512<<20, 0))
	m.observe(result.NewRow(0, "populate"))
	m.begin(reading(10*time.Second, 50, 5, 64<<20, 1)) // the populate phase's burn and memory are forgotten

	row := result.NewRow(11, "measure")
	row.Set(result.ColBrokerCPU, 3.5)
	row.Set(result.ColClientCPU, 1.25)
	row.Set(result.ColBrokerMem, 96<<20)
	m.observe(row)
	m.finish(reading(14*time.Second, 58, 6, 72<<20, 3))

	v := m.view(4_000_000)
	require.NotNil(t, v)
	assert.Equal(t, result.BrokerResources{
		CPUCoresMean: 2,
		CPUCoresPeak: 3.5,
		CPUNSPerMsg:  2000,
		GCCPUShare:   0.125,
		MemPeakBytes: 96 << 20,
		PeakRSSBytes: 4 * (72 << 20),
	}, v.Broker, "8 CPU-seconds over 4 s for 4M messages, 1 of them GC")
	require.NotNil(t, v.Client)
	assert.Equal(t, result.ClientResources{CPUCoresMean: 0.5, CPUCoresPeak: 1.25, PeakRSSBytes: 1 << 20}, *v.Client)
}

func TestResourceMeterNeedsBothEdges(t *testing.T) {
	var m resourceMeter
	assert.Nil(t, m.view(1), "a run that never measured, like recovery")
	m.begin(reading(0, 0, 0, 1, -1))
	assert.Nil(t, m.view(1), "a window that never closed")
	m.finish(usage{})
	assert.Nil(t, m.view(1), "a closing snapshot that failed")

	m.begin(reading(0, 1, 0, 1, -1))
	m.finish(reading(time.Second, 1, 0, 1, -1))
	v := m.view(0)
	require.NotNil(t, v)
	assert.Zero(t, v.Broker.CPUNSPerMsg, "no messages and no CPU leave the cost undefined")
	assert.Zero(t, v.Broker.GCCPUShare)
	assert.Nil(t, v.Client)
}
