// Command tuner is the online flush-knob tuner of EXPERIMENT.md §7: a third process that dials a running mikyu daemon, reads the bench's client-side latency and the daemon's metrics every control interval, decides, and applies knob changes through UpdateQueue. It imports only the public mikyu package.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/dmunish/mikyu"
)

// config is the tuner's command line.
type config struct {
	Target          string
	Queue           string
	Prefix          string
	Policy          string
	Out             string
	Series          string
	Interval        time.Duration
	Objective       time.Duration
	CommitTarget    float64
	Settle          time.Duration
	Seed            uint64
	Remember        int
	BaselineWindow  time.Duration
	Duration        time.Duration
	DiscoverTimeout time.Duration
	MaxFailures     int
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "tuner:", err)
		os.Exit(1)
	}
}

// run parses flags, finds the queue, and drives the loop until ctx ends, the duration passes, or the daemon goes away.
func run(args []string) error {
	cfg, err := parseFlags(args)
	if err != nil {
		return err
	}
	pol, err := newPolicy(cfg.Policy, policyOptions{
		Targets: targets{Latency: cfg.Objective, Commits: cfg.CommitTarget},
		Settle:  int((cfg.Settle + cfg.Interval - 1) / cfg.Interval), Seed: cfg.Seed, Remember: cfg.Remember,
	})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
		defer cancel()
	}

	client, err := mikyu.Dial(cfg.Target)
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }()

	name, err := discover(ctx, client, cfg)
	if err != nil {
		return err
	}
	series, err := openSeries(ctx, cfg.Series, cfg.DiscoverTimeout)
	if err != nil {
		return err
	}
	defer func() { _ = series.close() }()
	rec, err := newRecorder(cfg.Out)
	if err != nil {
		return err
	}
	defer func() { _ = rec.close() }()

	l := &loop{
		client: client, queue: name, pol: pol, rec: rec, series: series,
		baseline: baseline{size: int(cfg.BaselineWindow / cfg.Interval)}, maxFailures: cfg.MaxFailures,
	}
	select {
	case <-ctx.Done():
		return nil
	case <-time.After(rowMargin):
	}
	return l.run(ctx, cfg.Interval)
}

// parseFlags reads the command line into a config.
func parseFlags(args []string) (config, error) {
	var cfg config
	fs := flag.NewFlagSet("tuner", flag.ContinueOnError)
	fs.StringVar(&cfg.Target, "target", "", "daemon to dial, e.g. tcp://127.0.0.1:7420")
	fs.StringVar(&cfg.Queue, "queue", "", "log queue to tune; empty finds the first queue named with --queue-prefix")
	fs.StringVar(&cfg.Prefix, "queue-prefix", "bench-", "name prefix used to find the queue when --queue is empty")
	fs.StringVar(&cfg.Policy, "policy", "null", "tuner policy, named after its arm: null (N), ga, gt, gc, rs, sb, la or lt")
	fs.StringVar(&cfg.Out, "out", "tuner.csv", "CSV file, one row per control interval")
	fs.DurationVar(&cfg.Interval, "interval", 2*time.Second, "control interval")
	fs.StringVar(&cfg.Series, "series", "", "the running bench's series.csv, the latency signal; a glob matching one file, which may appear later")
	fs.DurationVar(&cfg.Objective, "objective", 0, "latency objective L_t: 1.1 × the static default's p99 at half capacity, from this session")
	fs.Float64Var(&cfg.CommitTarget, "commit-target", 0, "commit target C_t: the static default's wal_commits_per_sec at half capacity, from this session")
	fs.DurationVar(&cfg.Settle, "settle", 2*time.Second, "time discarded after a change before it is scored, rounded up to whole intervals")
	fs.Uint64Var(&cfg.Seed, "seed", 1, "seed of the policy's random draws")
	fs.IntVar(&cfg.Remember, "pso-remember", 3, "evaluations each particle remembers, so scores from an old load expire; 0 remembers all, as textbook PSO does")
	fs.DurationVar(&cfg.BaselineWindow, "baseline-window", time.Minute, "time in Hold the median p99 baseline covers")
	fs.DurationVar(&cfg.Duration, "duration", 0, "stop after this long; 0 runs until interrupted or the daemon goes away")
	fs.DurationVar(&cfg.DiscoverTimeout, "discover-timeout", time.Minute, "how long to wait for the queue, then for the bench's first measured row")
	fs.IntVar(&cfg.MaxFailures, "max-failures", 3, "consecutive failed Metrics calls before the tuner exits")
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	if cfg.Target == "" {
		return cfg, errors.New("--target is required")
	}
	if cfg.Series == "" {
		return cfg, errors.New("--series is required")
	}
	if cfg.Interval < time.Second {
		return cfg, errors.New("--interval must be at least 1s, the spacing of the bench's rows")
	}
	if cfg.Settle <= 0 {
		return cfg, errors.New("--settle must be positive: the first interval after a change always mixes both settings")
	}
	if cfg.Remember < 0 {
		return cfg, errors.New("--pso-remember cannot be negative")
	}
	if cfg.BaselineWindow < baselineMin*cfg.Interval {
		return cfg, fmt.Errorf("--baseline-window must cover at least %d intervals", baselineMin)
	}
	return cfg, nil
}

// discover returns the named queue, or waits for the first log queue whose name carries the prefix.
func discover(ctx context.Context, client mikyu.Client, cfg config) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.DiscoverTimeout)
	defer cancel()
	for {
		queues, err := client.ListQueues(ctx)
		if err == nil {
			for _, q := range queues {
				if q.Kind != mikyu.QueueKindLog {
					continue
				}
				if q.Name == cfg.Queue || (cfg.Queue == "" && strings.HasPrefix(q.Name, cfg.Prefix)) {
					return q.Name, nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("no log queue %q (prefix %q) appeared: %w", cfg.Queue, cfg.Prefix, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// errDaemonGone ends the loop cleanly once the daemon stops answering, which is how a run normally ends.
var errDaemonGone = errors.New("daemon stopped answering")

// errNoHistogram stops the tuner when the daemon collects no latency histograms, rather than reading zeros forever.
var errNoHistogram = errors.New("snapshot has no append_duration histogram; start the daemon with --metrics-histograms")

// loop is one tuner run's state between intervals.
type loop struct {
	client      mikyu.Client
	queue       string
	pol         policy
	rec         *recorder
	series      *seriesTail
	baseline    baseline
	smooth      median3
	maxFailures int

	prev     histogram
	prevAt   time.Time
	prevCmts int64
	primed   bool
	failures int
}

// run ticks every interval until ctx ends or the daemon stops answering.
func (l *loop) run(ctx context.Context, interval time.Duration) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := l.tick(ctx); errors.Is(err, errDaemonGone) {
			return nil
		} else if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// tick reads the client signal and one snapshot, decides, applies, and records the interval.
func (l *loop) tick(ctx context.Context) error {
	wall := time.Now()
	snap, err := l.client.Metrics(ctx)
	metricsNS := time.Since(wall).Nanoseconds()
	r := row{WallNS: wall.UnixNano(), MetricsNS: metricsNS, P99NS: -1, Delivered: -1, BrokerP99NS: -1, SignalNS: -1, BaselineNS: -1, Fitness: -1, BestWaitNS: -1, BestBytes: -1, WaitNS: -1, Bytes: -1, UpdateNS: -1}
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		l.failures++
		r.State, r.Decision, r.UpdateError = "error", "none", err.Error()
		l.stamp(&r)
		if werr := l.rec.write(r); werr != nil {
			return werr
		}
		if l.failures >= l.maxFailures {
			return errDaemonGone
		}
		return nil
	}
	l.failures = 0

	q, ok := snap.QueueOf(mikyu.QueueKindLog.String(), l.queue)
	if !ok {
		return fmt.Errorf("queue %s left the snapshot", l.queue)
	}
	obs := observation{At: snap.Timestamp}
	eff := q.EffectiveSpec(snap.Session)
	if v := eff.Flush.MaxWait; v != nil {
		obs.Current.Wait = v.Duration()
	}
	if v := eff.Flush.MaxBytes; v != nil {
		obs.Current.Bytes = *v
	}
	h, ok := q.Histograms["append_duration"]
	if !ok || len(h.Counts) == 0 {
		return errNoHistogram
	}
	cur := histogram{bounds: h.Bounds, counts: h.Counts}
	commits := q.Counters["wal_commits"]
	if l.primed {
		if d, ok := delta(l.prev, cur); ok {
			if d.total() > 0 {
				r.BrokerP99NS = int64(d.quantile(0.99) * float64(time.Second))
			}
		}
		if dt := snap.Timestamp.Sub(l.prevAt).Seconds(); dt > 0 {
			obs.Commits = float64(commits-l.prevCmts) / dt
		}
	}
	l.prev, l.prevAt, l.prevCmts, l.primed = cur, snap.Timestamp, commits, true

	sig, err := l.series.interval()
	if err != nil {
		return err
	}
	obs.Rows, obs.Samples, obs.P99, obs.Delivered, obs.Offered = sig.Rows, sig.Samples, sig.P99, sig.Delivered, sig.Offered
	obs.Baseline = l.baseline.value()
	if obs.Samples > 0 {
		obs.Signal = l.smooth.push(obs.P99)
		r.P99NS, r.SignalNS = obs.P99.Nanoseconds(), obs.Signal.Nanoseconds()
	}
	if obs.Baseline > 0 {
		r.BaselineNS = obs.Baseline.Nanoseconds()
	}
	r.Samples, r.Delivered, r.CommitsPerS = obs.Samples, obs.Delivered, obs.Commits

	dec := l.pol.Decide(obs)
	if obs.Samples == 0 {
		obs.P99 = 0
	}
	l.baseline.follow(dec.State, obs.P99)
	r.State, r.Decision = dec.State, "hold"
	if dec.Scored {
		r.Fitness = dec.Fitness
	}
	if dec.Best != (setting{}) {
		r.BestWaitNS, r.BestBytes = dec.Best.Wait.Nanoseconds(), dec.Best.Bytes
	}
	next := obs.Current
	if dec.Apply && dec.Next != obs.Current {
		next = dec.Next
		start := time.Now()
		err := l.client.UpdateQueue(ctx, l.queue, mikyu.WithMaxFlushWait(next.Wait), mikyu.WithMaxFlushBytes(next.Bytes))
		r.UpdateNS = time.Since(start).Nanoseconds()
		r.Decision = "apply:" + dec.Reason
		if err != nil {
			r.UpdateError = err.Error()
			next = obs.Current
		}
	}
	r.WaitNS, r.Bytes = next.Wait.Nanoseconds(), next.Bytes
	l.stamp(&r)
	return l.rec.write(r)
}

// stamp adds the tuner's own cumulative usage to r.
func (l *loop) stamp(r *row) {
	u := readUsage()
	r.CPUUserS, r.CPUSysS, r.PeakRSSBytes = u.UserS, u.SysS, u.PeakRSSBytes
}
