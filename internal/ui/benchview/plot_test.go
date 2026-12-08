package benchview

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/dmunish/mikyu/internal/bench/result"
	"github.com/dmunish/mikyu/internal/ui/style"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writePlotRun writes a result carrying events and a series of rows into a fresh run dir.
func writePlotRun(t *testing.T, events []result.EventView, rows ...result.SeriesRow) string {
	t.Helper()
	r := sampleResult()
	r.Events = events
	dir := writeRun(t, r)
	w, err := result.OpenSeries(dir)
	require.NoError(t, err)
	for _, row := range rows {
		require.NoError(t, w.Append(row))
	}
	require.NoError(t, w.Close())
	return dir
}

// row builds one series row with the given readings.
func row(t float64, readings map[result.Column]float64) result.SeriesRow {
	r := result.NewRow(t, "measure")
	for c, v := range readings {
		r.Set(c, v)
	}
	return r
}

func TestPlotRefusesUnknownMetric(t *testing.T) {
	dir := writePlotRun(t, nil)
	err := Plot(io.Discard, dir, []string{"throughput"}, style.PlainTheme())
	require.ErrorIs(t, err, ErrUnknownMetric)
	assert.Contains(t, err.Error(), "supported:")
	assert.Contains(t, err.Error(), "produce_p99_ns", "the error lists the series columns")
	assert.Contains(t, err.Error(), "broker_cpu_cores")
	assert.Contains(t, err.Error(), "broker_mem_bytes")
}

func TestPlotRendersChart(t *testing.T) {
	dir := writePlotRun(t, nil,
		row(1, map[result.Column]float64{result.ColProduceRate: 100}),
		row(2, map[result.Column]float64{result.ColProduceRate: 50}),
		row(3, map[result.Column]float64{result.ColProduceRate: 0}),
		row(4, nil),
	)
	var buf bytes.Buffer
	require.NoError(t, Plot(&buf, dir, []string{"produce_msgs_per_sec"}, style.PlainTheme()))
	out := buf.String()
	assert.Contains(t, out, "produce_msgs_per_sec (/s)  peak 100")
	assert.Contains(t, out, "1.0s |"+strings.Repeat("=", chartWidth)+"\n")
	assert.Contains(t, out, "2.0s |"+strings.Repeat("=", chartWidth/2)+"\n")
	assert.Contains(t, out, "3.0s |\n", "a zero reading has an empty bar")
	assert.Contains(t, out, "4.0s |-\n", "an absent reading is marked apart from zero")
}

func TestPlotMarksScheduleEvents(t *testing.T) {
	events := []result.EventView{
		{T: 1.5, Key: "max_flush_wait", Value: "1ms"},
		{T: 1.5, Key: "rate", Value: "500", Error: "boom"},
	}
	dir := writePlotRun(t, events,
		row(1, map[result.Column]float64{result.ColProduceRate: 10}),
		row(2, map[result.Column]float64{result.ColProduceRate: 10}),
	)
	var buf bytes.Buffer
	require.NoError(t, Plot(&buf, dir, nil, style.PlainTheme()))
	lines := strings.Split(buf.String(), "\n")
	require.Len(t, lines, 4)
	assert.NotContains(t, lines[1], "◆")
	assert.Contains(t, lines[2], "◆ max_flush_wait=1ms, rate=500 (failed)", "both changes mark the first row after them")
}

func TestPlotDefaultsToTheMeasuredSide(t *testing.T) {
	dir := writePlotRun(t, nil, row(1, map[result.Column]float64{result.ColConsumeRate: 10}))
	var buf bytes.Buffer
	require.NoError(t, Plot(&buf, dir, nil, style.PlainTheme()))
	assert.Contains(t, buf.String(), "consume_msgs_per_sec", "a consume run charts its consume rate")

	empty := writePlotRun(t, nil, row(1, nil))
	buf.Reset()
	require.NoError(t, Plot(&buf, empty, nil, style.PlainTheme()))
	assert.Contains(t, buf.String(), "produce_msgs_per_sec")
}

func TestPlotChartsSeveralColumns(t *testing.T) {
	dir := writePlotRun(t, nil, row(1, map[result.Column]float64{result.ColProduceP99: 2e6, result.ColWALCommitRate: 40}))
	var buf bytes.Buffer
	require.NoError(t, Plot(&buf, dir, []string{"produce_p99_ns", "wal_commits_per_sec"}, style.PlainTheme()))
	assert.Contains(t, buf.String(), "produce_p99_ns (ns)  peak 2000000")
	assert.Contains(t, buf.String(), "wal_commits_per_sec (/s)  peak 40")
}

func TestPlotNeedsARun(t *testing.T) {
	require.ErrorIs(t, Plot(io.Discard, t.TempDir(), nil, style.PlainTheme()), result.ErrNotARun)
}
