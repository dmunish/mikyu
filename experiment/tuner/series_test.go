package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const testHeader = "t,phase,offered_msgs_per_sec,send_backlog_msgs,produce_msgs_per_sec,produce_samples,produce_p50_ns,produce_p99_ns\n"

// benchSeries writes a series.csv under a bench-style run directory and returns its glob and a way to append.
func benchSeries(t *testing.T, content string) (pattern string, add func(string)) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "bench")
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "bench-1"), 0o755))
	f, err := os.Create(filepath.Join(dir, "bench-1", "series.csv"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	add = func(s string) {
		_, err := f.WriteString(s)
		require.NoError(t, err)
	}
	add(content)
	return filepath.Join(dir, "*", "series.csv"), add
}

func TestSeriesWeighsSecondsAndReportsDelivery(t *testing.T) {
	pattern, add := benchSeries(t, testHeader+"1.000,measure,1000.000,0,1000.000,100,1,10000000\n")
	s, err := openSeries(context.Background(), pattern, time.Second)
	require.NoError(t, err)
	defer s.close()
	add("2.000,measure,1000.000,0,400.000,300,1,30000000\n3.000,meas")
	got, err := s.interval()
	require.NoError(t, err)
	require.Equal(t, clientSignal{Rows: 2, Samples: 400, P99: 25 * time.Millisecond, Delivered: 0.7, Offered: 1000}, got)

	got, err = s.interval()
	require.NoError(t, err)
	require.Zero(t, got.Rows, "a half-written row waits for its newline")

	add("ure,1000.000,900,0.000,0,,\n4.000,drain,,,5000.000,10,1,99\n")
	got, err = s.interval()
	require.NoError(t, err)
	require.Equal(t, clientSignal{Rows: 1, Offered: 1000}, got, "a stalled second delivers nothing and has no p99; drain rows never count")

	add("5.000,measure,,,5000.000,10,1,20\n")
	got, err = s.interval()
	require.NoError(t, err)
	require.Equal(t, -1.0, got.Delivered, "a closed loop offers no load to compare with")
}

func TestOpenSeriesWaitsForTheFirstMeasuredRow(t *testing.T) {
	pattern, add := benchSeries(t, "")
	go func() {
		time.Sleep(100 * time.Millisecond)
		add(testHeader)
		time.Sleep(100 * time.Millisecond)
		add("1.000,measure,1000.000,0,1000.000,100,1,10000000\n")
	}()
	s, err := openSeries(context.Background(), pattern, 5*time.Second)
	require.NoError(t, err)
	defer s.close()
	got, err := s.interval()
	require.NoError(t, err)
	require.Equal(t, 1, got.Rows)
}

func TestOpenSeriesRejectsWrongFiles(t *testing.T) {
	_, err := openSeries(context.Background(), filepath.Join(t.TempDir(), "*", "series.csv"), 100*time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	pattern, _ := benchSeries(t, "t,phase\n")
	_, err = openSeries(context.Background(), pattern, time.Second)
	require.ErrorContains(t, err, "no offered_msgs_per_sec column")

	second := filepath.Join(filepath.Dir(filepath.Dir(pattern)), "bench-2")
	require.NoError(t, os.MkdirAll(second, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(second, "series.csv"), nil, 0o644))
	_, err = openSeries(context.Background(), pattern, time.Second)
	require.ErrorContains(t, err, "matches 2 files")
}
