package bench

import (
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dmunish/mikyu"
	"github.com/dmunish/mikyu/internal/bench/result"
	"github.com/dmunish/mikyu/internal/spec"
)

// Run executes one bench run against the embedded engine and returns its final result.
func Run(ctx context.Context, opts Options) (result.Result, error) {
	opts = normalizeOptions(opts)
	if err := opts.Workload.Validate(); err != nil {
		return result.Result{}, err
	}
	if err := spec.ValidateCreate(spec.Resolve(opts.Spec)); err != nil {
		return result.Result{}, err
	}
	if err := validateAccess(opts); err != nil {
		return result.Result{}, err
	}
	if err := validateMode(opts); err != nil {
		return result.Result{}, err
	}
	if err := validateScheduledSpecs(opts); err != nil {
		return result.Result{}, err
	}

	runID := opts.RunID
	if runID == "" {
		runID = generateRunID()
	}
	names := queueNames(runID, opts.Workload.Queues)

	handle, err := openClient(ctx, opts)
	if err != nil {
		return result.Result{}, err
	}
	defer func() { _ = handle.Cleanup() }()

	if opts.Access != AccessRemote {
		release, err := acquire(ctx, handle.Client, opts.Dir, runID, queueRefs(names, opts.Workload.Kind), handle.DaemonPID, !opts.NoCleanupStale, nil)
		if err != nil {
			return result.Result{}, err
		}
		defer func() { _ = release() }()
	}

	if err := createQueues(ctx, handle.Client, names, opts); err != nil {
		return result.Result{}, err
	}

	if opts.Access != AccessRemote && !opts.Persist {
		defer func() {
			for _, name := range names {
				_ = handle.Client.DeleteQueue(ctx, name)
			}
		}()
	}

	r := newRunner(opts, handle.Client, names)
	if err := r.openQueues(ctx); err != nil {
		return result.Result{}, err
	}

	env, err := newEnvelope(opts.Out, result.Result{
		Version:      result.CurrentVersion,
		RunID:        runID,
		Mode:         string(opts.Mode),
		Access:       string(opts.Access),
		AccessTarget: handle.Target,
		StartedAt:    r.origin,
		Spec:         opts.Spec,
		Workload:     opts.Workload.View(),
		Environment:  buildEnvironment(opts),
	})
	if err != nil {
		return result.Result{}, err
	}

	var obs *observer
	if !opts.DisableObservation && opts.Mode != ModeRecovery {
		obs = newObserver(r, env, opts.Stderr)
		obs.Start(ctx)
	}

	stopProgress := r.startProgress(ctx)
	runErr := r.dispatch(ctx)
	r.stopTimeline() // a mode that failed mid-window never reached endMeasure
	stopProgress()
	if obs != nil {
		obs.Stop()
	}
	if r.skippedSteps > 0 {
		env.AddNote(fmt.Sprintf("%d schedule steps fell after the measured window and were not applied", r.skippedSteps))
	}

	aborted := ""
	if runErr != nil {
		aborted = runErr.Error()
	}
	metrics := r.metrics()
	if metrics.Resources != nil && !r.separateClient() {
		env.AddNote("broker resources include the load generator; use --access daemon to separate them")
	}
	if err := env.Finish(metrics, r.phasesCopy(), r.events, aborted); err != nil && runErr == nil {
		runErr = err
	}
	return env.result(), runErr
}

// metrics renders the run's outcome: each side the mode drove, and the delivery age of a mix run.
func (r *runner) metrics() *result.MetricsView {
	span, size := r.measureSpan(), r.opts.Workload.MsgSize
	m := &result.MetricsView{
		BoundFired: r.boundFired(),
		Verified:   r.opts.Verify,
		Recovery:   r.recovery,
	}
	if r.drivesProduce() {
		m.Producers = r.producers.Summary(span, size)
	}
	if r.drivesConsume() {
		m.Consumers = r.consumers.Summary(span, size)
	}
	if r.tracksDelivery() && r.e2e.h.Len() > 0 {
		view := r.e2e.view()
		m.EndToEnd = &view
	}
	m.Resources = r.resources.view(r.costedMessages())
	return m
}

// costedMessages is what the broker's CPU per message divides by: messages written, or read in a consume run.
func (r *runner) costedMessages() int64 {
	if r.drivesProduce() {
		return r.producers.Messages()
	}
	return r.consumers.Messages()
}

// validateScheduledSpecs checks that every queue spec the schedule passes through is one a queue could be created with.
func validateScheduledSpecs(opts Options) error {
	s := opts.Spec
	for _, step := range opts.Workload.Schedule {
		if step.isRate() {
			continue
		}
		step.patch(&s)
		if err := spec.ValidateCreate(spec.Resolve(s)); err != nil {
			return fmt.Errorf("%w: schedule %s=%s at %s: %w", ErrUsage, step.Key, step.Value, step.At, err)
		}
	}
	return nil
}

// normalizeOptions fills the defaults the command layer leaves for the runner.
func normalizeOptions(opts Options) Options {
	if opts.Mode == "" {
		opts.Mode = DefaultMode
	}
	if opts.Access == "" {
		opts.Access = AccessEmbedded
	}
	if opts.Out == "" {
		opts.Out = "bench"
	}
	if opts.Stderr == nil {
		opts.Stderr = io.Discard
	}
	opts.Spec = opts.Spec.Merge(DefaultSpec())
	if opts.CPU > 0 {
		runtime.GOMAXPROCS(opts.CPU)
	}
	return opts
}

// validateAccess enforces the flag combination each access mode needs.
func validateAccess(opts Options) error {
	switch opts.Access {
	case AccessEmbedded, AccessDaemon:
		if opts.Dir == "" {
			return fmt.Errorf("%w: %s access requires --dir", ErrUsage, opts.Access)
		}
		if opts.Target != "" {
			return fmt.Errorf("%w: --dir and --target are mutually exclusive", ErrUsage)
		}
	case AccessRemote:
		if opts.Target == "" {
			return fmt.Errorf("%w: remote access requires --target", ErrUsage)
		}
	default:
		return fmt.Errorf("%w: unknown access %q", ErrUsage, opts.Access)
	}
	return nil
}

// validateMode enforces the constraints a single mode adds on top of access.
func validateMode(opts Options) error {
	if opts.Mode == ModeConsume && slices.ContainsFunc(opts.Workload.Schedule, Step.isRate) {
		return fmt.Errorf("%w: a consume run has no producers to pace; schedule rate in produce or mix mode", ErrUsage)
	}
	if opts.Mode != ModeRecovery {
		return nil
	}
	if len(opts.Workload.Schedule) > 0 {
		return fmt.Errorf("%w: recovery mode has no measured window to schedule", ErrUsage)
	}
	if opts.Workload.Queues > 1 {
		return errRecoveryQueues
	}
	if opts.Access != AccessEmbedded {
		return fmt.Errorf("%w: recovery mode requires embedded access", ErrUsage)
	}
	return nil
}

// runner holds everything one mode needs to drive a workload.
type runner struct {
	opts       Options
	client     mikyu.Client
	origin     time.Time // zero of the series clock
	producers  *Measure
	consumers  *Measure
	e2e        track  // delivery age, mix runs only
	pacer      *pacer // nil for a closed-loop run
	recovery   *result.RecoveryMetrics
	logQueues  []mikyu.LogQueue
	taskQueues []mikyu.TaskQueue
	queueNames []string

	seq        atomic.Uint64
	written    atomic.Int64
	consumed   atomic.Int64
	cursorPick atomic.Uint64
	cursorsMu  sync.Mutex
	cursors    []*queueCursor

	measureMu    sync.Mutex
	measureStart time.Time
	measureBegin time.Time
	measureEnd   time.Time
	resources    resourceMeter
	timeline     *timeline
	events       []result.EventView
	skippedSteps int

	phasesMu sync.Mutex
	phases   []result.PhaseView
	current  Phase
	bound    boundary
}

// newRunner builds the runner for one run; the series clock starts now.
func newRunner(opts Options, client mikyu.Client, names []string) *runner {
	r := &runner{
		opts:       opts,
		client:     client,
		origin:     time.Now(),
		queueNames: names,
		producers:  NewMeasure(),
		consumers:  NewMeasure(),
	}
	if opts.Workload.OpenLoop() {
		r.pacer = newPacer(opts.Workload.Batch, opts.Workload.Rate)
	}
	return r
}

// clock places t on the series clock, in seconds.
func (r *runner) clock(t time.Time) float64 { return t.Sub(r.origin).Seconds() }

// drivesProduce reports whether the mode measures producers.
func (r *runner) drivesProduce() bool { return r.opts.Mode == ModeProduce || r.opts.Mode == ModeMix }

// drivesConsume reports whether the mode measures consumers.
func (r *runner) drivesConsume() bool { return r.opts.Mode == ModeConsume || r.opts.Mode == ModeMix }

// tracksDelivery reports whether consumers read what the run's own producers just wrote, so a record's age is its delivery latency.
func (r *runner) tracksDelivery() bool { return r.opts.Mode == ModeMix }

// dispatch routes the run to its mode.
func (r *runner) dispatch(ctx context.Context) error {
	switch r.opts.Mode {
	case ModeProduce:
		return runProduce(ctx, r)
	case ModeConsume:
		return runConsume(ctx, r)
	case ModeMix:
		return runMix(ctx, r)
	case ModeRecovery:
		return runRecovery(ctx, r)
	default:
		return fmt.Errorf("%w: unknown mode %q", ErrUsage, r.opts.Mode)
	}
}

// openQueues resolves a driver handle for every queue the run created.
func (r *runner) openQueues(ctx context.Context) error {
	if r.isLog() {
		for _, name := range r.queueNames {
			q, err := r.client.Log(ctx, name)
			if err != nil {
				return err
			}
			r.logQueues = append(r.logQueues, q)
		}
		return nil
	}
	for _, name := range r.queueNames {
		q, err := r.client.Task(ctx, name)
		if err != nil {
			return err
		}
		r.taskQueues = append(r.taskQueues, q)
	}
	return nil
}

// isLog reports whether the run targets log queues.
func (r *runner) isLog() bool { return r.opts.Workload.Kind == KindLog }

// limitReached reports whether a byte budget or the measure-phase duration bound has fired.
func (r *runner) limitReached(moved int64) bool {
	w := r.opts.Workload
	if w.Bytes > 0 && moved >= w.Bytes {
		return true
	}
	return w.Duration > 0 && r.elapsedMeasure() >= w.Duration
}

// boundFired names the bound that stopped the run, or "drained" when the source ran out first.
func (r *runner) boundFired() string {
	w := r.opts.Workload
	switch {
	case w.CrashAfterBytes > 0:
		return "crash"
	case w.Bytes > 0 && r.moved() >= w.Bytes:
		return "bytes"
	case w.Duration > 0 && r.elapsedMeasure() >= w.Duration:
		return "duration"
	case w.Bytes > 0 || w.Duration > 0:
		return "drained"
	default:
		return ""
	}
}

// beginPhase opens a phase and reports it.
func (r *runner) beginPhase(p Phase) {
	r.phasesMu.Lock()
	r.current = p
	r.bound.begin(p, time.Now())
	r.phasesMu.Unlock()
	emitProgress(r.opts, ProgressEvent{
		Kind:  ProgressStart,
		Phase: p,
		Total: r.byteBound(),
	})
}

// endPhase closes the current phase into a view.
func (r *runner) endPhase(now time.Time) {
	r.phasesMu.Lock()
	p := r.current
	view := r.bound.close(now)
	r.phases = append(r.phases, view)
	r.phasesMu.Unlock()
	emitProgress(r.opts, ProgressEvent{Kind: ProgressEnd, Phase: p, Bytes: view.Bytes})
}

// addPhaseBytes accumulates bytes moved in the current phase.
func (r *runner) addPhaseBytes(n int64) {
	r.phasesMu.Lock()
	r.bound.add(n)
	r.phasesMu.Unlock()
}

func (r *runner) phaseBytes() int64 {
	r.phasesMu.Lock()
	defer r.phasesMu.Unlock()
	return r.bound.bytes
}

// moved returns the bytes this run has moved so far on its measured path.
func (r *runner) moved() int64 {
	if r.opts.Mode == ModeConsume {
		return r.consumed.Load()
	}
	return r.written.Load()
}

// byteBound returns the run's byte budget, or 0 when the run is duration bound.
func (r *runner) byteBound() int64 {
	switch w := r.opts.Workload; {
	case w.CrashAfterBytes > 0:
		return w.CrashAfterBytes
	case w.Bytes > 0:
		return w.Bytes
	default:
		return 0
	}
}

// phaseOf reports the phase in progress for the observer.
func (r *runner) phaseOf() Phase {
	r.phasesMu.Lock()
	defer r.phasesMu.Unlock()
	return r.current
}

// phasesCopy returns the completed phase views.
func (r *runner) phasesCopy() []result.PhaseView {
	r.phasesMu.Lock()
	defer r.phasesMu.Unlock()
	return slices.Clone(r.phases)
}

// beginMeasure starts the measured window, its resource reading, and the schedule that runs across it.
func (r *runner) beginMeasure(ctx context.Context) {
	r.resources.begin(r.usage(ctx))
	now := time.Now()
	r.measureMu.Lock()
	r.measureStart = now
	r.measureBegin = now
	r.measureMu.Unlock()
	if len(r.opts.Workload.Schedule) > 0 {
		r.timeline = r.startTimeline(ctx, now)
	}
}

// endMeasure closes the measured window, takes its closing resource reading, and stops the schedule.
func (r *runner) endMeasure(ctx context.Context) {
	r.measureMu.Lock()
	r.measureEnd = time.Now()
	r.measureMu.Unlock()
	r.resources.finish(r.usage(context.WithoutCancel(ctx)))
	r.stopTimeline()
}

// usage reads the resource counters now; a failed snapshot is an invalid reading.
func (r *runner) usage(ctx context.Context) usage {
	snapshot, err := r.client.Metrics(ctx)
	if err != nil {
		return usage{}
	}
	return readUsage(snapshot, r.separateClient())
}

// separateClient reports whether the bench runs in its own process, apart from the broker.
func (r *runner) separateClient() bool { return r.opts.Access != AccessEmbedded }

// stopTimeline ends a running schedule and keeps what it applied; it is safe to call again.
func (r *runner) stopTimeline() {
	if r.timeline != nil {
		r.events, r.skippedSteps = r.timeline.Stop()
		r.timeline = nil
	}
}

// measureSpan returns how long the measured window was.
func (r *runner) measureSpan() time.Duration {
	r.measureMu.Lock()
	defer r.measureMu.Unlock()
	if r.measureBegin.IsZero() || r.measureEnd.IsZero() {
		return 0
	}
	return r.measureEnd.Sub(r.measureBegin)
}

// elapsedMeasure returns how long the measured window has run so far.
func (r *runner) elapsedMeasure() time.Duration {
	r.measureMu.Lock()
	defer r.measureMu.Unlock()
	if r.measureStart.IsZero() {
		return 0
	}
	return time.Since(r.measureStart)
}

// queueRefs names each queue with the run's structural kind.
func queueRefs(names []string, kind string) []queueRef {
	refs := make([]queueRef, len(names))
	for i, name := range names {
		refs[i] = queueRef{Name: name, Kind: kind}
	}
	return refs
}

// createQueues declares every queue the run owns before the envelope opens.
func createQueues(ctx context.Context, client mikyu.Client, names []string, opts Options) error {
	opt := specOption(opts.Spec)
	for _, name := range names {
		var err error
		if opts.Workload.Kind == KindTask {
			_, err = client.CreateTask(ctx, name, opt)
		} else {
			_, err = client.CreateLog(ctx, name, opt)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// specOption applies a whole spec at the SDK boundary.
func specOption(s spec.Spec) mikyu.QueueOption {
	return func(dst *mikyu.Spec) { *dst = s }
}

// Cache states a run may record for the OS page cache.
const (
	cacheWarm    = "warm"
	cacheCold    = "cold"
	cacheUnknown = "unknown"
)

// buildEnvironment records the build and host the numbers came from, dropping the page cache when asked.
func buildEnvironment(opts Options) result.EnvironmentView {
	host, _ := os.Hostname()
	env := result.EnvironmentView{
		Host:            host,
		OS:              runtime.GOOS,
		Arch:            runtime.GOARCH,
		GoVersion:       runtime.Version(),
		SpecVersion:     spec.CurrentSpecVersion,
		BenchVersion:    result.CurrentVersion,
		ClientCPU:       runtime.GOMAXPROCS(0),
		CacheState:      cacheWarm,
		TimerOverheadNS: int64(TimerOverhead()),
	}
	if opts.Cold {
		verified, _ := dropCache(opts.Dir)
		env.ColdVerified = verified
		env.CacheState = cacheUnknown
		if verified {
			env.CacheState = cacheCold
		}
	}
	return env
}
