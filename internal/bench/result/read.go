package result

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

var (
	// ErrNotARun reports a directory without a bench envelope in it.
	ErrNotARun = errors.New("not a bench run")
	// ErrEnvelopeVersion reports an envelope this build cannot read.
	ErrEnvelopeVersion = errors.New("unsupported envelope version")
	// ErrCompareMismatch reports envelopes that cannot be compared, such as runs of different modes.
	ErrCompareMismatch = errors.New("bench runs cannot be compared")
)

// ReadResult reads and validates <dir>/result.json.
func ReadResult(dir string) (Result, error) {
	data, err := os.ReadFile(filepath.Join(dir, resultFileName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Result{}, ErrNotARun
		}
		return Result{}, err
	}
	var r Result
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return Result{}, err
	}
	if r.Version != CurrentVersion {
		return Result{}, ErrEnvelopeVersion
	}
	return r, nil
}

// ReadSeries reads every observation from <dir>/series.csv; a header from another schema is ErrEnvelopeVersion.
func ReadSeries(dir string) ([]SeriesRow, error) {
	file, err := os.Open(filepath.Join(dir, seriesFileName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotARun
		}
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	reader.ReuseRecord = true
	header, err := reader.Read()
	if errors.Is(err, io.EOF) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if strings.Join(header, ",")+"\n" != seriesHeader() {
		return nil, fmt.Errorf("%w: series.csv header does not match this build", ErrEnvelopeVersion)
	}
	var rows []SeriesRow
	for line := 2; ; line++ {
		rec, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return rows, nil
		}
		if err != nil {
			return nil, err
		}
		row, err := parseRow(rec)
		if err != nil {
			return nil, fmt.Errorf("result: series.csv line %d: %w", line, err)
		}
		rows = append(rows, row)
	}
}

// IsRun reports whether dir holds both envelope files.
func IsRun(dir string) bool {
	for _, name := range []string{resultFileName, seriesFileName} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			return false
		}
	}
	return true
}

// parseRow decodes one record; an empty cell is an absent reading.
func parseRow(rec []string) (SeriesRow, error) {
	t, err := strconv.ParseFloat(rec[0], 64)
	if err != nil {
		return SeriesRow{}, err
	}
	row := NewRow(t, rec[1])
	for c := range numColumns {
		cell := rec[2+int(c)]
		if cell == "" {
			continue
		}
		v, err := strconv.ParseFloat(cell, 64)
		if err != nil {
			return SeriesRow{}, fmt.Errorf("%s: %w", Columns[c].Key, err)
		}
		row.Set(c, v)
	}
	return row, nil
}
