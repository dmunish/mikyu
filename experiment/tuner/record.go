package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// columns is the tuner.csv header, EXPERIMENT.md §7.4.
var columns = []string{
	"wall_ns", "metrics_ns", "samples", "p99_ns", "delivered", "broker_p99_ns", "signal_p99_ns", "baseline_ns",
	"commits_per_sec", "state", "decision", "wait_ns", "bytes", "fitness", "best_wait_ns", "best_bytes", "update_ns", "update_error",
	"cpu_user_s", "cpu_sys_s", "peak_rss_bytes",
}

// row is one control interval; a negative reading is written as an empty cell.
type row struct {
	WallNS       int64
	MetricsNS    int64
	Samples      uint64
	P99NS        int64
	Delivered    float64
	BrokerP99NS  int64
	SignalNS     int64
	BaselineNS   int64
	CommitsPerS  float64
	State        string
	Decision     string
	WaitNS       int64
	Bytes        int64
	Fitness      float64
	BestWaitNS   int64
	BestBytes    int64
	UpdateNS     int64
	UpdateError  string
	CPUUserS     float64
	CPUSysS      float64
	PeakRSSBytes int64
}

// recorder writes one unbuffered line per row, so a killed tuner loses nothing it already wrote.
type recorder struct {
	f *os.File
}

// newRecorder creates path and writes the header.
func newRecorder(path string) (*recorder, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	if _, err := f.WriteString(strings.Join(columns, ",") + "\n"); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &recorder{f: f}, nil
}

// write appends one row.
func (r *recorder) write(x row) error {
	cells := []string{
		strconv.FormatInt(x.WallNS, 10),
		optInt(x.MetricsNS),
		strconv.FormatUint(x.Samples, 10),
		optInt(x.P99NS),
		optFloat(x.Delivered),
		optInt(x.BrokerP99NS),
		optInt(x.SignalNS),
		optInt(x.BaselineNS),
		strconv.FormatFloat(x.CommitsPerS, 'f', 3, 64),
		x.State,
		x.Decision,
		optInt(x.WaitNS),
		optInt(x.Bytes),
		optFloat(x.Fitness),
		optInt(x.BestWaitNS),
		optInt(x.BestBytes),
		optInt(x.UpdateNS),
		csvText(x.UpdateError),
		strconv.FormatFloat(x.CPUUserS, 'f', 6, 64),
		strconv.FormatFloat(x.CPUSysS, 'f', 6, 64),
		strconv.FormatInt(x.PeakRSSBytes, 10),
	}
	_, err := fmt.Fprintln(r.f, strings.Join(cells, ","))
	return err
}

// close closes the file.
func (r *recorder) close() error { return r.f.Close() }

// optInt renders v, or an empty cell when v is negative (absent).
func optInt(v int64) string {
	if v < 0 {
		return ""
	}
	return strconv.FormatInt(v, 10)
}

// optFloat renders v, or an empty cell when v is negative (absent).
func optFloat(v float64) string {
	if v < 0 {
		return ""
	}
	return strconv.FormatFloat(v, 'f', 4, 64)
}

// csvText quotes a free-text cell when it needs quoting.
func csvText(s string) string {
	if !strings.ContainsAny(s, ",\"\n") {
		return s
	}
	return `"` + strings.ReplaceAll(strings.ReplaceAll(s, "\n", " "), `"`, `""`) + `"`
}
