package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	measurePhase = "measure"              // the only bench phase whose rows are a signal
	seriesPoll   = 50 * time.Millisecond  // how often startup looks for the file and its first row
	rowMargin    = 500 * time.Millisecond // how long after a row the control loop ticks, so jitter never moves a row between intervals
)

// clientRow is one second of the bench's own readings.
type clientRow struct {
	Offered float64 // messages/s; NaN in a closed loop
	Rate    float64 // messages/s acknowledged
	Samples uint64  // append calls completed
	P99     float64 // corrected p99 in ns; NaN when no call completed
}

// clientSignal is what the client saw over one control interval.
type clientSignal struct {
	Rows      int
	Samples   uint64
	P99       time.Duration // sample-weighted mean of the per-second p99s; 0 with no samples
	Delivered float64       // acknowledged over offered messages; -1 when nothing was offered
	Offered   float64       // mean messages/s offered; 0 when nothing was
}

// seriesTail follows a running bench's series.csv, which gains one complete row per second.
type seriesTail struct {
	f       *os.File
	partial []byte // bytes after the last newline read so far
	width   int
	cols    map[string]int
	pending []clientRow
}

// seriesColumns are the columns the tuner reads, by the name the bench gives them.
var seriesColumns = []string{"phase", "offered_msgs_per_sec", "produce_msgs_per_sec", "produce_samples", "produce_p99_ns"}

// openSeries waits for the one file matching pattern to hold a measured row, then returns its tail.
func openSeries(ctx context.Context, pattern string, limit time.Duration) (*seriesTail, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	var s *seriesTail
	for {
		if s == nil {
			paths, err := filepath.Glob(pattern)
			if err != nil {
				return nil, fmt.Errorf("--series %q: %w", pattern, err)
			}
			if len(paths) > 1 {
				return nil, fmt.Errorf("--series %q matches %d files, want one", pattern, len(paths))
			}
			if len(paths) == 1 {
				f, err := os.Open(paths[0])
				if err != nil {
					return nil, err
				}
				s = &seriesTail{f: f}
			}
		}
		if s != nil {
			if err := s.poll(); err != nil {
				_ = s.close()
				return nil, err
			}
			if len(s.pending) > 0 {
				return s, nil
			}
		}
		select {
		case <-ctx.Done():
			if s != nil {
				_ = s.close()
			}
			return nil, fmt.Errorf("no measured row in --series %q: %w", pattern, ctx.Err())
		case <-time.After(seriesPoll):
		}
	}
}

// close closes the file.
func (s *seriesTail) close() error { return s.f.Close() }

// poll reads what the bench appended since the last call and keeps the measured rows, leaving an unfinished line for later.
func (s *seriesTail) poll() error {
	b, err := io.ReadAll(s.f)
	if err != nil {
		return err
	}
	s.partial = append(s.partial, b...)
	for {
		i := slices.Index(s.partial, '\n')
		if i < 0 {
			return nil
		}
		line := strings.TrimSuffix(string(s.partial[:i]), "\r")
		s.partial = s.partial[i+1:]
		if err := s.line(strings.Split(line, ",")); err != nil {
			return err
		}
	}
}

// line takes the header first, then one row at a time.
func (s *seriesTail) line(cells []string) error {
	if s.cols == nil {
		cols := make(map[string]int, len(seriesColumns))
		for _, name := range seriesColumns {
			i := slices.Index(cells, name)
			if i < 0 {
				return fmt.Errorf("series has no %s column", name)
			}
			cols[name] = i
		}
		s.cols, s.width = cols, len(cells)
		return nil
	}
	if len(cells) != s.width {
		return fmt.Errorf("series row has %d cells, want %d", len(cells), s.width)
	}
	if cells[s.cols["phase"]] != measurePhase {
		return nil
	}
	var errs error
	read := func(name string) float64 {
		text := cells[s.cols[name]]
		if text == "" {
			return math.NaN()
		}
		v, err := strconv.ParseFloat(text, 64)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("series column %s: %w", name, err))
		}
		return v
	}
	row := clientRow{Offered: read("offered_msgs_per_sec"), Rate: read("produce_msgs_per_sec"), P99: read("produce_p99_ns")}
	if n := read("produce_samples"); n > 0 {
		row.Samples = uint64(n)
	}
	if errs != nil {
		return errs
	}
	s.pending = append(s.pending, row)
	return nil
}

// interval folds every row since the last call into one reading.
func (s *seriesTail) interval() (clientSignal, error) {
	if err := s.poll(); err != nil {
		return clientSignal{}, err
	}
	rows := s.pending
	s.pending = nil
	return summarize(rows), nil
}

// summarize weights each second's p99 by its samples, and compares acknowledged with offered messages.
func summarize(rows []clientRow) clientSignal {
	out := clientSignal{Rows: len(rows), Delivered: -1}
	var weighted, offered, rate float64
	for _, r := range rows {
		if r.Samples > 0 && !math.IsNaN(r.P99) {
			weighted += r.P99 * float64(r.Samples)
			out.Samples += r.Samples
		}
		if !math.IsNaN(r.Offered) {
			offered += r.Offered
			if !math.IsNaN(r.Rate) {
				rate += r.Rate
			}
		}
	}
	if out.Samples > 0 {
		out.P99 = time.Duration(weighted / float64(out.Samples))
	}
	if offered > 0 {
		out.Delivered, out.Offered = rate/offered, offered/float64(len(rows))
	}
	return out
}
