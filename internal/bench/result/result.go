package result

import (
	"time"

	"github.com/dmunish/mikyu/internal/spec"
)

// Result is the result.json document: what ran, against what, and what it measured.
type Result struct {
	Version      int             `json:"version"`
	RunID        string          `json:"run_id"`
	Mode         string          `json:"mode"`
	Access       string          `json:"access"`
	AccessTarget string          `json:"access_target,omitempty"`
	StartedAt    time.Time       `json:"started_at"`
	EndedAt      time.Time       `json:"ended_at,omitzero"`
	Complete     bool            `json:"complete"`
	Aborted      string          `json:"aborted,omitempty"`
	Spec         spec.Spec       `json:"spec"`
	Workload     WorkloadView    `json:"workload"`
	Environment  EnvironmentView `json:"environment"`
	Phases       []PhaseView     `json:"phases"`
	Metrics      *MetricsView    `json:"metrics,omitempty"`
	Events       []EventView     `json:"events,omitempty"`
	Notes        []string        `json:"notes,omitempty"`
}

// WorkloadView is the resolved workload as the envelope records it.
type WorkloadView struct {
	Kind       string     `json:"kind"`
	Queues     int        `json:"queues"`
	MsgSize    int        `json:"msg_size"`
	Bytes      int64      `json:"bytes,omitempty"`
	Duration   string     `json:"duration,omitempty"`
	Rate       uint64     `json:"rate,omitempty"`
	Schedule   []StepView `json:"schedule,omitempty"`
	Workers    int        `json:"workers"`
	Batch      int        `json:"batch"`
	Keys       int        `json:"keys,omitempty"`
	Preload    int64      `json:"preload,omitempty"`
	AckRate    float64    `json:"ack_rate,omitempty"`
	CrashAfter int64      `json:"crash_after_bytes,omitempty"`
	Seed       uint32     `json:"seed"`
}

// StepView is one scheduled change as the workload declared it: at At into the measured window, Key takes Value.
type StepView struct {
	At    string `json:"at"`
	Key   string `json:"key"`
	Value string `json:"value"`
}

// EventView is one scheduled change as it actually happened; T is on the series clock.
type EventView struct {
	T      float64 `json:"t"`
	At     string  `json:"at"`
	Key    string  `json:"key"`
	Value  string  `json:"value"`
	TookNS int64   `json:"took_ns,omitempty"`
	Error  string  `json:"error,omitempty"`
}

// EnvironmentView records the host and build the numbers were produced on.
type EnvironmentView struct {
	Host            string `json:"host"`
	OS              string `json:"os"`
	Arch            string `json:"arch"`
	Kernel          string `json:"kernel,omitempty"`
	Filesystem      string `json:"filesystem,omitempty"`
	GoVersion       string `json:"go_version"`
	SpecVersion     uint16 `json:"spec_version"`
	BenchVersion    int    `json:"bench_version"`
	GitSHA          string `json:"git_sha,omitempty"`
	ClientCPU       int    `json:"client_cpu"`
	DaemonCPU       int    `json:"daemon_cpu,omitempty"`
	CacheState      string `json:"cache_state"`
	ColdVerified    bool   `json:"cold_verified,omitempty"`
	TimerOverheadNS int64  `json:"timer_overhead_ns,omitempty"`
}

// PhaseView is one completed stretch of a run.
type PhaseView struct {
	Name     string `json:"name"`
	Duration string `json:"duration"`
	Bytes    int64  `json:"bytes"`
}

// MetricsView is the measured outcome; each side is present only when the mode drove it.
type MetricsView struct {
	Producers  *SideView        `json:"producers,omitempty"`
	Consumers  *SideView        `json:"consumers,omitempty"`
	EndToEnd   *HistogramView   `json:"end_to_end,omitempty"`
	Verified   bool             `json:"verified"`
	BoundFired string           `json:"bound_fired"`
	Recovery   *RecoveryMetrics `json:"recovery,omitempty"`
	Resources  *ResourcesView   `json:"resources,omitempty"`
}

// ResourcesView is what the measured window cost each process, from its cumulative counters at the window's edges.
type ResourcesView struct {
	Broker BrokerResources  `json:"broker"`
	Client *ClientResources `json:"client,omitempty"` // nil when the bench is the broker's own process
}

// BrokerResources is the cost of the process running the engine; peaks are the largest series row.
type BrokerResources struct {
	CPUCoresMean float64 `json:"cpu_cores_mean"`
	CPUCoresPeak float64 `json:"cpu_cores_peak"`
	CPUNSPerMsg  float64 `json:"cpu_ns_per_msg"` // per message written, or read in a consume run
	GCCPUShare   float64 `json:"gc_cpu_share"`
	MemPeakBytes int64   `json:"mem_peak_bytes"` // held by the Go runtime
	PeakRSSBytes int64   `json:"peak_rss_bytes"` // OS-reported since the process started; counts mapped segment pages
}

// ClientResources is the cost of the bench process when it is not the broker.
type ClientResources struct {
	CPUCoresMean float64 `json:"cpu_cores_mean"`
	CPUCoresPeak float64 `json:"cpu_cores_peak"`
	PeakRSSBytes int64   `json:"peak_rss_bytes"`
}

// SideView is one direction of traffic: Latency runs from the intended start, Service from the actual call.
type SideView struct {
	Messages        int64         `json:"messages"`
	ThroughputMsgs  float64       `json:"throughput_msgs_per_sec"`
	ThroughputBytes float64       `json:"throughput_bytes_per_sec"`
	Latency         HistogramView `json:"latency"`
	Service         HistogramView `json:"service"`
	TailSamplesNS   []int64       `json:"tail_samples_ns,omitempty"`
}

// RecoveryMetrics times the three milestones of a crash-recovery run.
type RecoveryMetrics struct {
	TimeToOpenNS         int64 `json:"time_to_open_ns"`
	TimeToFirstReadNS    int64 `json:"time_to_first_read_ns"`
	TimeToFullRecoveryNS int64 `json:"time_to_full_recovery_ns"`
}

// HistogramView is a latency summary in nanoseconds.
type HistogramView struct {
	P50  int64 `json:"p50_ns"`
	P90  int64 `json:"p90_ns"`
	P95  int64 `json:"p95_ns"`
	P99  int64 `json:"p99_ns"`
	P999 int64 `json:"p999_ns"`
	Max  int64 `json:"max_ns"`
}
