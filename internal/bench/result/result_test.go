package result

import (
	"flag"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dmunish/mikyu/internal/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var update = flag.Bool("update", false, "rewrite golden files")

// golden compares out against the committed testdata file, or rewrites it under -update.
// Newlines are normalized because a checkout with autocrlf rewrites the golden's LF as CRLF.
func golden(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if *update {
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, got, 0o644))
		return
	}
	want, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		t.Skipf("golden %s is missing; run with -update to create it", path)
	}
	require.NoError(t, err)
	assert.Equal(t, normalizeNewlines(want), normalizeNewlines(got))
}

func normalizeNewlines(b []byte) string {
	return strings.ReplaceAll(strings.ReplaceAll(string(b), "\r\n", "\n"), "\r", "\n")
}

// sampleResult is a fully populated envelope, complete run with recovery metrics absent.
func sampleResult() Result {
	started := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	return Result{
		Version:      CurrentVersion,
		RunID:        "bench-177261981234567890",
		Mode:         "produce",
		Access:       "embedded",
		AccessTarget: "",
		StartedAt:    started,
		EndedAt:      started.Add(5 * time.Second),
		Complete:     true,
		Spec: spec.Spec{
			Storage: spec.StorageSpec{
				Durability: new(spec.Durability(spec.DurabilitySync)),
				MaxSegment: new(int64(67108864)),
			},
		},
		Workload: WorkloadView{
			Kind:     "log",
			Queues:   1,
			MsgSize:  256,
			Duration: "5s",
			Rate:     10000,
			Schedule: []StepView{
				{At: "2s", Key: "max_flush_wait", Value: "1ms"},
				{At: "3s", Key: "rate", Value: "20k"},
			},
			Workers: 8,
			Batch:   1,
			Seed:    42,
		},
		Environment: EnvironmentView{
			Host:            "bench-host",
			OS:              "linux",
			Arch:            "amd64",
			GoVersion:       "go1.27.0",
			SpecVersion:     spec.CurrentSpecVersion,
			BenchVersion:    CurrentVersion,
			ClientCPU:       8,
			CacheState:      "warm",
			TimerOverheadNS: 42,
		},
		Phases: []PhaseView{
			{Name: "measure", Duration: "5s", Bytes: 4096},
		},
		Metrics: &MetricsView{
			Producers: &SideView{
				Messages:        1200000,
				ThroughputMsgs:  240123.5,
				ThroughputBytes: 62914560,
				Latency: HistogramView{
					P50: 42000, P90: 180000, P95: 400000, P99: 1200000, P999: 4000000, Max: 8100000,
				},
				Service: HistogramView{
					P50: 40000, P90: 150000, P95: 350000, P99: 900000, P999: 3000000, Max: 7000000,
				},
				TailSamplesNS: []int64{8100000, 7000000, 4000000},
			},
			Verified:   true,
			BoundFired: "duration",
			Resources: &ResourcesView{
				Broker: BrokerResources{
					CPUCoresMean: 2.4, CPUCoresPeak: 3.1, CPUNSPerMsg: 1800, GCCPUShare: 0.06,
					MemPeakBytes: 182 << 20, PeakRSSBytes: 640 << 20,
				},
				Client: &ClientResources{CPUCoresMean: 0.9, CPUCoresPeak: 1.2, PeakRSSBytes: 48 << 20},
			},
		},
		Events: []EventView{
			{T: 3.5, At: "2s", Key: "max_flush_wait", Value: "1ms", TookNS: 250000},
			{T: 4.5, At: "3s", Key: "rate", Value: "20k"},
		},
		Notes: []string{"observation enabled"},
	}
}

func TestResultGolden(t *testing.T) {
	got, err := marshalIndent(sampleResult())
	require.NoError(t, err)
	golden(t, "result.json", got)
}

// A checkout with autocrlf rewrites the golden's newlines, so the comparison must not depend on them.
func TestNormalizeNewlines(t *testing.T) {
	assert.Equal(t, "a\nb\nc\n", normalizeNewlines([]byte("a\r\nb\rc\n")))
	assert.Equal(t, "", normalizeNewlines(nil))
}

func TestResultRoundTrip(t *testing.T) {
	dir := t.TempDir()
	want := sampleResult()
	require.NoError(t, WriteResult(dir, want))

	got, err := ReadResult(dir)
	require.NoError(t, err)
	assert.Equal(t, want, got)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, entries, 1, "the temp file must not survive an atomic write")
}

func TestWriteResultCreatesDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "run")
	require.NoError(t, WriteResult(dir, sampleResult()))
	got, err := ReadResult(dir)
	require.NoError(t, err)
	assert.Equal(t, "bench-177261981234567890", got.RunID)
}

func TestVersionCheck(t *testing.T) {
	dir := t.TempDir()
	r := sampleResult()
	r.Version = 999
	require.NoError(t, WriteResult(dir, r))

	_, err := ReadResult(dir)
	require.ErrorIs(t, err, ErrEnvelopeVersion)
}

func TestReadResultRejectsUnknownFields(t *testing.T) {
	dir := t.TempDir()
	body := `{"version":2,"run_id":"x","surprise":true}`
	require.NoError(t, os.WriteFile(filepath.Join(dir, resultFileName), []byte(body), 0o644))

	_, err := ReadResult(dir)
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrEnvelopeVersion)
}

func TestSeriesStreaming(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenSeries(dir)
	require.NoError(t, err)

	first := NewRow(1, "populate")
	first.Set(ColProduceRate, 1000.5)
	first.Set(ColProduceP99, 30)
	second := NewRow(2, "measure")
	second.Set(ColOfferedRate, 2000)
	second.Set(ColCacheHitRatio, 0.25)
	second.Set(ColStoredBytes, 1<<30)
	third := NewRow(3, "measure")
	want := []SeriesRow{first, second, third}
	for _, row := range want {
		require.NoError(t, w.Append(row))
	}
	require.NoError(t, w.Close())

	got, err := ReadSeries(dir)
	require.NoError(t, err)
	require.Len(t, got, len(want))
	for i := range want {
		assert.True(t, want[i].Equal(got[i]), "row %d round-trips", i)
	}
	_, ok := got[2].Get(ColProduceRate)
	assert.False(t, ok, "an absent reading stays absent on disk")
}

func TestSeriesWritesEmptyCellsForAbsentReadings(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenSeries(dir)
	require.NoError(t, err)
	row := NewRow(1.25, "measure")
	row.Set(ColProduceP99, 1234.6)
	row.Set(ColBrokerCPU, 12.3456)
	require.NoError(t, w.Append(row))
	require.NoError(t, w.Close())

	data, err := os.ReadFile(filepath.Join(dir, seriesFileName))
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	require.Len(t, lines, 2)
	cells := strings.Split(lines[1], ",")
	require.Len(t, cells, 2+int(numColumns))
	assert.Equal(t, "1.250", cells[0])
	assert.Equal(t, "1235", cells[2+int(ColProduceP99)], "nanoseconds are whole numbers")
	assert.Equal(t, "12.346", cells[2+int(ColBrokerCPU)])
	assert.Empty(t, cells[2+int(ColProduceRate)], "an absent reading is an empty cell, never zero")
}

func TestSeriesRowSetDropsInfinity(t *testing.T) {
	row := NewRow(0, "measure")
	row.Set(ColWALCommitRecords, math.Inf(1))
	_, ok := row.Get(ColWALCommitRecords)
	assert.False(t, ok)
	row.Set(ColWALCommitRecords, 0)
	v, ok := row.Get(ColWALCommitRecords)
	assert.True(t, ok, "zero is a reading, not an absence")
	assert.Zero(t, v)
}

func TestColumnTableIsComplete(t *testing.T) {
	seen := map[string]bool{}
	for c := range numColumns {
		spec := c.Spec()
		require.NotEmpty(t, spec.Key, "column %d has no key", c)
		assert.NotEmpty(t, spec.Doc, "column %s has no doc", spec.Key)
		assert.NotEmpty(t, spec.Unit, "column %s has no unit", spec.Key)
		assert.False(t, seen[spec.Key], "column %s is declared twice", spec.Key)
		seen[spec.Key] = true
		got, ok := LookupColumn(spec.Key)
		assert.True(t, ok)
		assert.Equal(t, c, got)
	}
	_, ok := LookupColumn("throughput")
	assert.False(t, ok)
}

func TestSeriesEmptyAfterHeader(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenSeries(dir)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	got, err := ReadSeries(dir)
	require.NoError(t, err)
	assert.Empty(t, got)

	head, err := os.ReadFile(filepath.Join(dir, seriesFileName))
	require.NoError(t, err)
	assert.Equal(t, seriesHeader(), string(head))
	assert.True(t, strings.HasPrefix(string(head), "t,phase,offered_msgs_per_sec,"))
}

func TestReadSeriesRejectsShortRow(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, seriesFileName), []byte(seriesHeader()+"1,measure\n"), 0o644))

	_, err := ReadSeries(dir)
	require.Error(t, err)
}

func TestReadSeriesRejectsGarbageCell(t *testing.T) {
	dir := t.TempDir()
	row := "1,measure" + strings.Repeat(",x", int(numColumns)) + "\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, seriesFileName), []byte(seriesHeader()+row), 0o644))

	_, err := ReadSeries(dir)
	require.ErrorContains(t, err, "offered_msgs_per_sec")
}

func TestReadSeriesRejectsAnotherSchema(t *testing.T) {
	dir := t.TempDir()
	old := "t,phase,client_msgs_in_flight,client_throughput_msgs_per_sec\n1,measure,0,10\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, seriesFileName), []byte(old), 0o644))

	_, err := ReadSeries(dir)
	require.ErrorIs(t, err, ErrEnvelopeVersion)
}

func TestIsRun(t *testing.T) {
	dir := t.TempDir()
	assert.False(t, IsRun(dir))

	require.NoError(t, WriteResult(dir, sampleResult()))
	assert.False(t, IsRun(dir), "result.json alone is not a run")

	w, err := OpenSeries(dir)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	assert.True(t, IsRun(dir))

	assert.False(t, IsRun(filepath.Join(dir, "absent")))
}

func TestReadResultMissing(t *testing.T) {
	_, err := ReadResult(t.TempDir())
	require.ErrorIs(t, err, ErrNotARun)

	_, err = ReadSeries(t.TempDir())
	require.ErrorIs(t, err, ErrNotARun)
}
