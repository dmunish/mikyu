package bench

import (
	"sync"
	"time"

	"github.com/dmunish/mikyu"
	"github.com/dmunish/mikyu/internal/bench/result"
)

// usage is one reading of the cumulative counters the resource columns and summary diff.
type usage struct {
	valid bool

	brokerAt      time.Time // the broker's own clock, so its deltas never mix two hosts' clocks
	brokerCPU     float64   // CPU-seconds
	brokerGC      float64   // GC CPU-seconds, the runtime's estimate
	brokerMem     int64     // bytes the Go runtime holds from the OS
	brokerPeakRSS int64

	clientAt      time.Time // zero when the bench is the broker's own process
	clientCPU     float64
	clientPeakRSS int64
}

// readUsage takes a reading from one broker snapshot and, when the bench runs apart from the broker, from the bench process.
func readUsage(snapshot mikyu.Metrics, separateClient bool) usage {
	heap := snapshot.Runtime.Heap
	u := usage{
		valid:         true,
		brokerAt:      snapshot.Timestamp,
		brokerCPU:     snapshot.Process.CPUSecondsUser + snapshot.Process.CPUSecondsSys,
		brokerGC:      snapshot.GC.CPUSeconds,
		brokerMem:     heap.Sys - heap.Released,
		brokerPeakRSS: snapshot.Process.PeakRSSBytes,
	}
	if separateClient {
		host := readHostStats()
		u.clientAt, u.clientCPU, u.clientPeakRSS = time.Now(), host.CPUSeconds, host.PeakRSSBytes
	}
	return u
}

// hasClient reports whether the reading carries the bench process's own counters.
func (u usage) hasClient() bool { return !u.clientAt.IsZero() }

// cores is CPU-seconds per wall second between two cumulative readings; false when there is no interval.
func cores(cpu0, cpu1 float64, t0, t1 time.Time) (float64, bool) {
	wall := t1.Sub(t0).Seconds()
	if wall <= 0 || cpu1 < cpu0 {
		return 0, false
	}
	return (cpu1 - cpu0) / wall, true
}

// sampleResources fills the resource columns: memory from cur, CPU from the change since prev.
func sampleResources(row *result.SeriesRow, prev, cur usage) {
	row.Set(result.ColBrokerMem, float64(cur.brokerMem))
	if !prev.valid {
		return
	}
	if c, ok := cores(prev.brokerCPU, cur.brokerCPU, prev.brokerAt, cur.brokerAt); ok {
		row.Set(result.ColBrokerCPU, c)
	}
	if c, ok := cores(prev.brokerGC, cur.brokerGC, prev.brokerAt, cur.brokerAt); ok {
		row.Set(result.ColBrokerGCCPU, c)
	}
	if prev.hasClient() && cur.hasClient() {
		if c, ok := cores(prev.clientCPU, cur.clientCPU, prev.clientAt, cur.clientAt); ok {
			row.Set(result.ColClientCPU, c)
		}
	}
}

// resourceMeter keeps what the measure-window summary needs: the counters at the window's edges and the peaks between.
type resourceMeter struct {
	mu         sync.Mutex
	start, end usage
	brokerPeak float64
	clientPeak float64
	memPeak    int64
}

// begin opens the window at a reading and forgets any earlier peaks.
func (m *resourceMeter) begin(u usage) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.start, m.end = u, usage{}
	m.brokerPeak, m.clientPeak, m.memPeak = 0, 0, u.brokerMem
}

// finish closes the window at a reading.
func (m *resourceMeter) finish(u usage) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.end = u
	m.memPeak = max(m.memPeak, u.brokerMem)
}

// observe folds one measure-phase series row into the peaks.
func (m *resourceMeter) observe(row result.SeriesRow) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if v, ok := row.Get(result.ColBrokerCPU); ok {
		m.brokerPeak = max(m.brokerPeak, v)
	}
	if v, ok := row.Get(result.ColClientCPU); ok {
		m.clientPeak = max(m.clientPeak, v)
	}
	if v, ok := row.Get(result.ColBrokerMem); ok {
		m.memPeak = max(m.memPeak, int64(v))
	}
}

// view summarizes the window; messages is what the CPU per message divides by. It is nil without both edge readings.
func (m *resourceMeter) view(messages int64) *result.ResourcesView {
	m.mu.Lock()
	defer m.mu.Unlock()
	start, end := m.start, m.end
	if !start.valid || !end.valid {
		return nil
	}
	cpu := end.brokerCPU - start.brokerCPU
	mean, _ := cores(start.brokerCPU, end.brokerCPU, start.brokerAt, end.brokerAt)
	v := &result.ResourcesView{Broker: result.BrokerResources{
		CPUCoresMean: mean,
		CPUCoresPeak: m.brokerPeak,
		MemPeakBytes: m.memPeak,
		PeakRSSBytes: end.brokerPeakRSS,
	}}
	if messages > 0 && cpu > 0 {
		v.Broker.CPUNSPerMsg = cpu * float64(time.Second) / float64(messages)
	}
	if cpu > 0 {
		v.Broker.GCCPUShare = min(1, max(0, (end.brokerGC-start.brokerGC)/cpu))
	}
	if start.hasClient() && end.hasClient() {
		clientMean, _ := cores(start.clientCPU, end.clientCPU, start.clientAt, end.clientAt)
		v.Client = &result.ClientResources{
			CPUCoresMean: clientMean,
			CPUCoresPeak: m.clientPeak,
			PeakRSSBytes: end.clientPeakRSS,
		}
	}
	return v
}
