package benchview

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/dmunish/mikyu/internal/bench/result"
	"github.com/dmunish/mikyu/internal/ui/style"
)

// ErrUnknownMetric reports a metric the series does not carry.
var ErrUnknownMetric = errors.New("unknown bench metric")

// chartWidth is the number of columns one bar spans.
const chartWidth = 60

// defaultPlots are charted, first present wins, when the caller names no column.
var defaultPlots = []result.Column{result.ColProduceRate, result.ColConsumeRate}

// Plot writes one ASCII chart per requested series column, marking where the run's schedule changed something.
func Plot(w io.Writer, dir string, metrics []string, theme style.Theme) error {
	r, err := result.ReadResult(dir)
	if err != nil {
		return err
	}
	rows, err := result.ReadSeries(dir)
	if err != nil {
		return err
	}
	columns, err := plotColumns(metrics, rows)
	if err != nil {
		return err
	}
	marks := eventMarks(rows, r.Events)
	for _, c := range columns {
		fmt.Fprint(w, chart(theme, c, rows, marks))
	}
	return nil
}

// plotColumns resolves the requested names, or picks the first default column the run measured.
func plotColumns(names []string, rows []result.SeriesRow) ([]result.Column, error) {
	if len(names) == 0 {
		for _, c := range defaultPlots {
			if measured(rows, c) {
				return []result.Column{c}, nil
			}
		}
		return defaultPlots[:1], nil
	}
	columns := make([]result.Column, 0, len(names))
	for _, name := range names {
		c, ok := result.LookupColumn(name)
		if !ok {
			return nil, fmt.Errorf("%w: %q; supported: %s", ErrUnknownMetric, name, strings.Join(result.ColumnKeys(), ", "))
		}
		columns = append(columns, c)
	}
	return columns, nil
}

// measured reports whether any row carries a reading for c.
func measured(rows []result.SeriesRow, c result.Column) bool {
	for _, row := range rows {
		if _, ok := row.Get(c); ok {
			return true
		}
	}
	return false
}

// eventMarks labels the first row at or after each schedule event with the changes made there.
func eventMarks(rows []result.SeriesRow, events []result.EventView) map[int]string {
	marks := map[int]string{}
	for _, e := range events {
		for i, row := range rows {
			if row.T < e.T {
				continue
			}
			label := e.Key + "=" + e.Value
			if e.Error != "" {
				label += " (failed)"
			}
			if marks[i] != "" {
				label = marks[i] + ", " + label
			}
			marks[i] = label
			break
		}
	}
	return marks
}

// chart renders one column's per-second bars scaled to its peak; a second without a reading has no bar.
func chart(t style.Theme, c result.Column, rows []result.SeriesRow, marks map[int]string) string {
	spec := c.Spec()
	peak := 0.0
	for _, row := range rows {
		if v, ok := row.Get(c); ok {
			peak = max(peak, v)
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s (%s)  peak %s\n", t.Paint(t.Accent).Render(spec.Key), spec.Unit, formatValue(peak))
	for i, row := range rows {
		bar := strings.Repeat(" ", chartWidth)
		if v, ok := row.Get(c); !ok {
			bar = "-" + strings.Repeat(" ", chartWidth-1)
		} else if peak > 0 {
			filled := int(v/peak*chartWidth + 0.5)
			bar = strings.Repeat("=", filled) + strings.Repeat(" ", chartWidth-filled)
		}
		line := fmt.Sprintf("%7.1fs |%s", row.T, bar)
		if mark := marks[i]; mark != "" {
			line += " ◆ " + mark
		}
		b.WriteString(strings.TrimRight(line, " ") + "\n")
	}
	return b.String()
}

// formatValue renders a chart reading without decoration.
func formatValue(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}
