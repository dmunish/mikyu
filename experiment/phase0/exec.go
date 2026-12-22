package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/dmunish/mikyu/internal/bench/result"
)

// execOptions say where the binaries live and where runs keep their data.
type execOptions struct {
	Campaign string
	Mikyu    string
	Tuner    string
	DataRoot string
	KeepData bool
	DryRun   bool
	Only     string // run only IDs with this prefix
	Log      func(format string, args ...any)
}

// record is driver.json: what the driver itself saw around one run.
type record struct {
	ID            string    `json:"id"`
	Target        string    `json:"target"`
	DataDir       string    `json:"data_dir"`
	StartedAt     time.Time `json:"started_at"`
	EndedAt       time.Time `json:"ended_at"`
	FreeBytes     int64     `json:"free_bytes_before"` // free space on the data disk, which moves SSD write latency
	BenchArgs     []string  `json:"bench_args"`
	TunerArgs     []string  `json:"tuner_args,omitempty"`
	BenchError    string    `json:"bench_error,omitempty"`
	DaemonError   string    `json:"daemon_error,omitempty"`
	TunerError    string    `json:"tuner_error,omitempty"`
	BenchComplete bool      `json:"bench_complete"`
}

// executeCampaign runs every manifest entry that has no complete result yet, in manifest order.
func executeCampaign(ctx context.Context, o execOptions) error {
	m, err := readManifest(o.Campaign)
	if err != nil {
		return err
	}
	done, failed := 0, 0
	for i, r := range m.Runs {
		if o.Only != "" && !strings.HasPrefix(r.ID, o.Only) {
			continue
		}
		dir := filepath.Join(o.Campaign, r.ID)
		if complete(dir) {
			done++
			continue
		}
		o.Log("[%d/%d] %s", i+1, len(m.Runs), r.ID)
		if err := executeRun(ctx, o, r, dir); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failed++
			o.Log("  failed: %v", err)
			continue
		}
		done++
	}
	o.Log("complete: %d, failed: %d", done, failed)
	if failed > 0 {
		return fmt.Errorf("%d runs failed; rerun to retry them", failed)
	}
	return nil
}

// complete reports whether dir holds a finished run: a complete bench envelope, and no failed tuner beside it.
func complete(dir string) bool {
	if !benchComplete(dir) {
		return false
	}
	b, err := os.ReadFile(filepath.Join(dir, "driver.json"))
	if err != nil {
		return errors.Is(err, os.ErrNotExist)
	}
	var rec record
	return json.Unmarshal(b, &rec) == nil && rec.TunerError == ""
}

// benchComplete reports whether dir holds a bench envelope marked complete.
func benchComplete(dir string) bool {
	benchDir, ok := benchRun(dir)
	if !ok {
		return false
	}
	r, err := result.ReadResult(benchDir)
	return err == nil && r.Complete
}

// benchRun finds the envelope under dir/bench, where the bench makes one directory per run ID.
func benchRun(dir string) (string, bool) {
	out := filepath.Join(dir, "bench")
	entries, _ := os.ReadDir(out)
	for _, e := range entries {
		if sub := filepath.Join(out, e.Name()); e.IsDir() && result.IsRun(sub) {
			return sub, true
		}
	}
	return "", false
}

// executeRun starts a daemon on a fresh data directory, an optional tuner beside it, and the bench against it over remote access.
func executeRun(ctx context.Context, o execOptions, r run, dir string) error {
	r, err := resolve(o.Campaign, r)
	if err != nil && o.DryRun {
		o.Log("  %v", err)
		return nil
	}
	if err != nil {
		return err
	}
	dataDir := filepath.Join(o.DataRoot, r.ID)
	port, err := freePort()
	if err != nil {
		return err
	}
	target := fmt.Sprintf("tcp://127.0.0.1:%d", port)
	rec := record{ID: r.ID, Target: target, DataDir: dataDir, BenchArgs: benchArgs(r, target, filepath.Join(dir, "bench"))}
	if r.Tuner != "" {
		rec.TunerArgs = tunerArgs(r, target, dir)
	}
	if o.DryRun {
		o.Log("  %s %s", o.Mikyu, strings.Join(daemonArgs(dataDir, target), " "))
		if r.Tuner != "" {
			o.Log("  %s %s", o.Tuner, strings.Join(rec.TunerArgs, " "))
		}
		o.Log("  %s %s", o.Mikyu, strings.Join(rec.BenchArgs, " "))
		return nil
	}

	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	if err := os.RemoveAll(dataDir); err != nil {
		return err
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if !o.KeepData {
		defer func() { _ = os.RemoveAll(dataDir) }()
	}
	rec.FreeBytes = freeBytes(dataDir)
	rec.StartedAt = time.Now().UTC()

	daemon, err := start(o.Mikyu, daemonArgs(dataDir, target), filepath.Join(dir, "daemon.log"))
	if err != nil {
		return err
	}
	defer daemon.stop()
	if err := waitListening(ctx, port, 10*time.Second); err != nil {
		return fmt.Errorf("daemon on %s: %w", target, err)
	}

	var tuner *proc
	if r.Tuner != "" {
		if tuner, err = start(o.Tuner, rec.TunerArgs, filepath.Join(dir, "tuner.log")); err != nil {
			return err
		}
		defer tuner.stop()
	}

	benchCtx, cancel := context.WithTimeout(ctx, time.Duration(r.Duration)+3*time.Minute)
	defer cancel()
	benchErr := runToEnd(benchCtx, o.Mikyu, rec.BenchArgs, filepath.Join(dir, "bench.log"))

	stopDaemon(o.Mikyu, target)
	if err := daemon.waitOrKill(15 * time.Second); err != nil {
		rec.DaemonError = err.Error()
	}
	if tuner != nil {
		if err := tuner.waitOrKill(10 * time.Second); err != nil {
			rec.TunerError = err.Error()
		}
	}
	rec.EndedAt = time.Now().UTC()
	rec.BenchComplete = benchComplete(dir)
	if benchErr != nil {
		rec.BenchError = benchErr.Error()
	}
	if err := writeRecord(dir, rec); err != nil {
		return err
	}
	if benchErr != nil {
		return benchErr
	}
	if !rec.BenchComplete {
		return errors.New("bench exited without a complete result")
	}
	if rec.TunerError != "" {
		return fmt.Errorf("tuner: %s", rec.TunerError)
	}
	return nil
}

// connections is the bench's pool: one per producer and consumer worker, plus its observer, so no append waits for a socket.
func connections(r run) int { return 2*r.Workers + 2 }

// daemonArgs starts a foreground daemon with latency histograms on, which the tuner and the commit p99 need.
func daemonArgs(dataDir, target string) []string {
	return []string{"daemon", "run", "--data-dir", dataDir, "--target", target, "--metrics-histograms", "--log-level", "warn", "--max-connections", "256"}
}

// benchArgs renders one run as a bench command line over remote access.
func benchArgs(r run, target, out string) []string {
	args := []string{
		"--max-connections", strconv.Itoa(connections(r)),
		"bench", "run", "--quiet",
		"--mode", r.Mode, "--access", "remote", "--target", target, "--out", out,
		"--kind", "log", "--queues", "1",
		"--msg-size", strconv.Itoa(r.MsgSize), "--workers", strconv.Itoa(r.Workers), "--batch", strconv.Itoa(r.Batch),
		"--duration", goDur(time.Duration(r.Duration)),
		"--durability", "sync",
		"--max-flush-wait", goDur(time.Duration(r.Wait)), "--max-flush-bytes", strconv.FormatInt(r.Bytes, 10),
	}
	if r.Rate > 0 {
		args = append(args, "--rate", strconv.FormatInt(r.Rate, 10))
	}
	if r.Cache > 0 {
		args = append(args, "--max-cache", strconv.FormatInt(r.Cache, 10))
	}
	if r.RollAge > 0 {
		args = append(args, "--max-segment-age", goDur(time.Duration(r.RollAge)))
	}
	if r.Schedule != "" {
		args = append(args, "--schedule", r.Schedule)
	}
	return args
}

// tunerArgs runs the tuner for the bench's measured window plus slack; the daemon stopping ends it sooner. The bench names its own run directory, so the series path is a glob.
func tunerArgs(r run, target, dir string) []string {
	args := []string{
		"--target", target, "--policy", r.Tuner,
		"--series", filepath.Join(dir, "bench", "*", "series.csv"), "--out", filepath.Join(dir, "tuner.csv"),
		"--duration", goDur(time.Duration(r.Duration) + 2*time.Minute),
	}
	if r.Targets != nil {
		args = append(args,
			"--objective", goDur(time.Duration(r.Targets.Objective)),
			"--commit-target", strconv.FormatFloat(r.Targets.Commits, 'f', 3, 64),
			"--seed", strconv.FormatUint(r.TunerSeed, 10))
	}
	return args
}

// goDur renders d as ASCII Go duration text, so no µ reaches a command line.
func goDur(d time.Duration) string { return strings.ReplaceAll(d.String(), "µ", "u") }

// proc is one child process and its log file.
type proc struct {
	cmd  *exec.Cmd
	log  *os.File
	done chan error
}

// start launches bin with its output in logPath.
func start(bin string, args []string, logPath string) (*proc, error) {
	f, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(bin, args...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		_ = f.Close()
		return nil, err
	}
	p := &proc{cmd: cmd, log: f, done: make(chan error, 1)}
	go func() { p.done <- cmd.Wait() }()
	return p, nil
}

// waitOrKill waits up to grace for the process to exit on its own, then kills it.
func (p *proc) waitOrKill(grace time.Duration) error {
	select {
	case err := <-p.done:
		p.done <- err
		return exitErr(err)
	case <-time.After(grace):
		_ = p.cmd.Process.Kill()
		err := <-p.done
		p.done <- err
		return fmt.Errorf("killed after %s", grace)
	}
}

// stop kills the process if it is still running and closes its log.
func (p *proc) stop() {
	select {
	case err := <-p.done:
		p.done <- err
	default:
		_ = p.cmd.Process.Kill()
		p.done <- <-p.done
	}
	_ = p.log.Close()
}

// exitErr drops the error a clean exit reports.
func exitErr(err error) error {
	var ee *exec.ExitError
	if errors.As(err, &ee) && ee.ExitCode() == 0 {
		return nil
	}
	return err
}

// runToEnd runs bin to completion under ctx with its output in logPath.
func runToEnd(ctx context.Context, bin string, args []string, logPath string) error {
	f, err := os.Create(logPath)
	if err != nil {
		return err
	}
	defer f.Close()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Stdout, cmd.Stderr = f, f
	cmd.WaitDelay = 10 * time.Second
	return cmd.Run()
}

// stopDaemon asks the daemon to drain and exit, the way an operator would.
func stopDaemon(bin, target string) {
	cmd := exec.Command(bin, "daemon", "stop", "--yes", "--target", target)
	_ = cmd.Run()
}

// freePort asks the kernel for an unused loopback port.
func freePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port, nil
}

// waitListening polls the port until it accepts a connection.
func waitListening(ctx context.Context, port int, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	for {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("not listening after %s", limit)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// writeRecord writes dir/driver.json.
func writeRecord(dir string, rec record) error {
	b, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "driver.json"), append(b, '\n'), 0o644)
}
