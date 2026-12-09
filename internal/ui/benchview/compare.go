package benchview

import (
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"charm.land/lipgloss/v2"
	"github.com/dmunish/mikyu/internal/bench/result"
	"github.com/dmunish/mikyu/internal/spec"
	"github.com/dmunish/mikyu/internal/ui/human"
	"github.com/dmunish/mikyu/internal/ui/style"
)

// compareCapColumns is where a diff starts warning about width.
const compareCapColumns = 6

// Compare writes a side-by-side configuration and metrics diff across runs of one mode.
func Compare(w io.Writer, dirs []string, theme style.Theme, fm human.Formatter) error {
	if len(dirs) == 0 {
		return fmt.Errorf("%w: compare needs at least one run", result.ErrCompareMismatch)
	}
	results := make([]result.Result, len(dirs))
	for i, dir := range dirs {
		r, err := result.ReadResult(dir)
		if err != nil {
			return err
		}
		results[i] = r
	}
	if err := sameMode(results); err != nil {
		return err
	}

	rows := append(configRows(results, fm), metricsRows(results, fm)...)
	parts := []string{
		compareHeader(theme, results),
		compareTable(theme, results, rows),
		renderNotes(theme, compareNotes(results, rows)),
	}
	_, err := lipgloss.Fprintln(w, trimTrailing(strings.Join(nonEmpty(parts), "\n")))
	return err
}

// compareRow is one line of the diff across the compared runs.
type compareRow struct {
	label   string
	values  []string
	differs bool
}

// sameMode rejects runs that do not share a mode.
func sameMode(results []result.Result) error {
	mode := results[0].Mode
	for _, r := range results[1:] {
		if r.Mode != mode {
			return result.ErrCompareMismatch
		}
	}
	return nil
}

// compareHeader names the mode and the run count.
func compareHeader(t style.Theme, results []result.Result) string {
	return t.Paint(t.Accent).Render(fmt.Sprintf("bench compare · %d runs · mode %s", len(results), results[0].Mode))
}

// compareTable lays the rows out one column per run, marking rows that differ.
func compareTable(t style.Theme, results []result.Result, rows []compareRow) string {
	headers := make([]string, len(results)+1)
	headers[0] = "FIELD"
	for i, r := range results {
		headers[i+1] = r.RunID
	}
	tableRows := make([][]string, 0, len(rows))
	for _, row := range rows {
		paint, marker := t.Paint(t.Label), "  "
		if row.differs {
			paint, marker = t.Paint(t.Text), "* "
		}
		cells := make([]string, len(row.values)+1)
		cells[0] = paint.Render(marker + row.label)
		for i, v := range row.values {
			cells[i+1] = paint.Render(v)
		}
		tableRows = append(tableRows, cells)
	}
	return t.DataTable(headers, tableRows, nil)
}

// configRows diffs the queue and workload configuration across runs.
func configRows(results []result.Result, fm human.Formatter) []compareRow {
	dimensions := []struct {
		label string
		value func(result.Result) string
	}{
		{"access", func(r result.Result) string { return r.Access }},
		{"kind", func(r result.Result) string { return r.Workload.Kind }},
		{"durability", func(r result.Result) string { return string(*effective(r).Storage.Durability) }},
		{"max segment", func(r result.Result) string { return fm.Bytes(*effective(r).Storage.MaxSegment) }},
		{"max cache", func(r result.Result) string { return fm.Bytes(*effective(r).Storage.MaxCache) }},
		{"msg size", func(r result.Result) string { return fm.Bytes(int64(r.Workload.MsgSize)) }},
		{"workers", func(r result.Result) string { return fm.Count(int64(r.Workload.Workers)) }},
		{"batch", func(r result.Result) string { return strconv.Itoa(r.Workload.Batch) }},
		{"offered rate", func(r result.Result) string { return offeredRate(fm, r.Workload) }},
		{"max flush wait", func(r result.Result) string { return effective(r).Flush.MaxWait.Duration().String() }},
		{"max flush bytes", func(r result.Result) string { return fm.Bytes(*effective(r).Flush.MaxBytes) }},
	}
	rows := make([]compareRow, 0, len(dimensions))
	for _, d := range dimensions {
		values := valuesOf(results, d.value)
		rows = append(rows, compareRow{label: d.label, values: values, differs: differs(values)})
	}
	return rows
}

// metricsRows diffs the measured outcome across runs, one block per side either run measured.
func metricsRows(results []result.Result, fm human.Formatter) []compareRow {
	type dimension struct {
		label string
		value func(result.Result) string
	}
	var dims []dimension
	sides := []struct {
		name string
		of   func(*result.MetricsView) *result.SideView
	}{
		{"produce", func(m *result.MetricsView) *result.SideView { return m.Producers }},
		{"consume", func(m *result.MetricsView) *result.SideView { return m.Consumers }},
	}
	for _, side := range sides {
		if !anyMetric(results, func(m *result.MetricsView) bool { return side.of(m) != nil }) {
			continue
		}
		read := func(fn func(*result.SideView) string) func(result.Result) string {
			return metricString(func(m *result.MetricsView) string {
				if v := side.of(m); v != nil {
					return fn(v)
				}
				return "-"
			})
		}
		dims = append(dims,
			dimension{side.name + " rate", read(func(v *result.SideView) string { return fm.Count(int64(v.ThroughputMsgs)) + " msg/s" })},
			dimension{side.name + " bytes/s", read(func(v *result.SideView) string { return fm.Rate(v.ThroughputBytes) })},
			dimension{side.name + " p50", read(func(v *result.SideView) string { return fm.Measured(time.Duration(v.Latency.P50)) })},
			dimension{side.name + " p99", read(func(v *result.SideView) string { return fm.Measured(time.Duration(v.Latency.P99)) })},
			dimension{side.name + " max", read(func(v *result.SideView) string { return fm.Measured(time.Duration(v.Latency.Max)) })},
			dimension{side.name + " messages", read(func(v *result.SideView) string { return fm.Count(v.Messages) })},
		)
	}
	if anyMetric(results, func(m *result.MetricsView) bool { return m.EndToEnd != nil }) {
		dims = append(dims, dimension{"delivery p99", metricString(func(m *result.MetricsView) string {
			if m.EndToEnd == nil {
				return "-"
			}
			return fm.Measured(time.Duration(m.EndToEnd.P99))
		})})
	}
	if anyMetric(results, func(m *result.MetricsView) bool { return m.Resources != nil }) {
		broker := func(fn func(result.BrokerResources) string) func(result.Result) string {
			return metricString(func(m *result.MetricsView) string {
				if m.Resources == nil {
					return "-"
				}
				return fn(m.Resources.Broker)
			})
		}
		dims = append(dims,
			dimension{"broker cores", broker(func(b result.BrokerResources) string { return fm.Cores(b.CPUCoresMean) })},
			dimension{"cpu per msg", broker(func(b result.BrokerResources) string { return fm.Measured(time.Duration(b.CPUNSPerMsg)) })},
			dimension{"gc share", broker(func(b result.BrokerResources) string { return fm.Percent(b.GCCPUShare) })},
			dimension{"broker mem peak", broker(func(b result.BrokerResources) string { return fm.Bytes(b.MemPeakBytes) })},
		)
	}
	if anyMetric(results, func(m *result.MetricsView) bool { return m.Resources != nil && m.Resources.Client != nil }) {
		dims = append(dims, dimension{"client cores", metricString(func(m *result.MetricsView) string {
			if m.Resources == nil || m.Resources.Client == nil {
				return "-"
			}
			return fm.Cores(m.Resources.Client.CPUCoresMean)
		})})
	}
	dims = append(dims,
		dimension{"bound", metricString(func(m *result.MetricsView) string { return m.BoundFired })},
		dimension{"verified", metricString(func(m *result.MetricsView) string { return yesNo(m.Verified) })},
	)
	rows := make([]compareRow, 0, len(dims))
	for _, d := range dims {
		values := valuesOf(results, d.value)
		rows = append(rows, compareRow{label: d.label, values: values, differs: differs(values)})
	}
	return rows
}

// anyMetric reports whether any run's metrics satisfy has.
func anyMetric(results []result.Result, has func(*result.MetricsView) bool) bool {
	for _, r := range results {
		if r.Metrics != nil && has(r.Metrics) {
			return true
		}
	}
	return false
}

// offeredRate names a run's pacing: closed loop, a fixed rate, or a schedule.
func offeredRate(fm human.Formatter, w result.WorkloadView) string {
	scheduled := slices.ContainsFunc(w.Schedule, func(s result.StepView) bool { return s.Key == "rate" })
	switch {
	case scheduled:
		return "scheduled"
	case w.Rate > 0:
		return fm.Count(int64(w.Rate)) + " msg/s"
	default:
		return "closed loop"
	}
}

// metricString reads one dimension from a run's metrics, or "-" when the run recorded none.
func metricString(fn func(*result.MetricsView) string) func(result.Result) string {
	return func(r result.Result) string {
		if r.Metrics == nil {
			return "-"
		}
		return fn(r.Metrics)
	}
}

// effective resolves a run's sparse spec over the built-ins.
func effective(r result.Result) spec.Spec {
	return r.Spec.Effective(spec.Spec{}, spec.Builtin())
}

// valuesOf collects one dimension from every run.
func valuesOf(results []result.Result, value func(result.Result) string) []string {
	values := make([]string, len(results))
	for i, r := range results {
		values[i] = value(r)
	}
	return values
}

// differs reports whether any value deviates from the first.
func differs(values []string) bool {
	for _, v := range values[1:] {
		if v != values[0] {
			return true
		}
	}
	return false
}

// compareNotes explains the markers and groups runs by access.
func compareNotes(results []result.Result, rows []compareRow) []string {
	var notes []string
	for _, row := range rows {
		if row.differs {
			notes = append(notes, "* "+row.label+" differs")
		}
	}
	if access := accessSummary(results); access != "" {
		notes = append(notes, access)
	}
	if len(results) > compareCapColumns {
		notes = append(notes, fmt.Sprintf("note: %d columns may overflow your terminal", len(results)))
	}
	return notes
}

// accessSummary groups runs by how they reached the server.
func accessSummary(results []result.Result) string {
	groups := map[string][]string{}
	var order []string
	for _, r := range results {
		if _, ok := groups[r.Access]; !ok {
			order = append(order, r.Access)
		}
		groups[r.Access] = append(groups[r.Access], r.RunID)
	}
	if len(order) <= 1 {
		return ""
	}
	parts := make([]string, 0, len(order))
	for _, access := range order {
		verb := "use"
		if len(groups[access]) == 1 {
			verb = "uses"
		}
		parts = append(parts, strings.Join(groups[access], ", ")+" "+verb+" "+access)
	}
	return strings.Join(parts, "; ")
}

// renderNotes writes the diff notes dimly.
func renderNotes(t style.Theme, notes []string) string {
	if len(notes) == 0 {
		return ""
	}
	return t.Paint(t.Label).Render(strings.Join(notes, "\n"))
}
