package bench

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dmunish/mikyu/internal/bench/result"
	"github.com/dmunish/mikyu/internal/spec"
)

// Queue kinds a run may target; the kind is a directory, so it is declared, never inferred.
const (
	KindLog  = "log"
	KindTask = "task"
)

// Param is one row of the workload table: how a knob is named on every surface and which field it sets.
type Param struct {
	Key      string
	Kind     spec.Kind
	Modes    []Mode
	EnvName  string
	FlagName string
	Doc      string
	Default  string
	Apply    func(*Workload, spec.Value)

	// typeName and parse override Kind's generic text form for rows with their own syntax.
	typeName string
	parse    func(string) (spec.Value, error)
}

// Workload is the resolved, validated description of what a run puts through a queue.
type Workload struct {
	Kind            string
	Queues          int
	MsgSize         int
	Bytes           int64
	Duration        time.Duration
	Rate            uint64
	Schedule        []Step
	Workers         int
	Batch           int
	Keys            int
	Preload         int64
	AckRate         float64
	CrashAfterBytes int64
	Seed            uint32
}

// Table is the canonical workload parameter list, in help order.
var Table = buildTable()

// buildTable derives every surface name from the key, so a row cannot drift out of the naming rule.
func buildTable() []Param {
	table := []Param{
		{Key: "kind", Kind: spec.KindString, Default: KindLog,
			Doc:   "Queue kind: log or task",
			Apply: func(w *Workload, v spec.Value) { w.Kind = v.Text() }},
		{Key: "queues", Kind: spec.KindInt, Default: "1",
			Doc:   "Number of queues to spread load across",
			Apply: func(w *Workload, v spec.Value) { w.Queues = v.Int() }},
		{Key: "msg_size", Kind: spec.KindBytes, Default: "1024",
			Doc:   "Payload size in bytes",
			Apply: func(w *Workload, v spec.Value) { w.MsgSize = int(v.Bytes()) }},
		{Key: "bytes", Kind: spec.KindBytes,
			Doc:   "Total bytes to write before stopping",
			Apply: func(w *Workload, v spec.Value) { w.Bytes = v.Bytes() }},
		{Key: "duration", Kind: spec.KindDuration,
			Doc:   "Total measure-phase duration",
			Apply: func(w *Workload, v spec.Value) { w.Duration = v.Duration() }},
		{Key: "rate", Kind: spec.KindInt, Modes: []Mode{ModeProduce, ModeMix}, Default: "0",
			Doc:      "Offered messages/s (100k, 1.5M); 0 runs closed-loop unless the schedule sets a rate",
			typeName: "rate", parse: parseRateValue,
			Apply: func(w *Workload, v spec.Value) { w.Rate = uint64(v.Int()) }},
		{Key: "schedule", Kind: spec.KindString, Modes: []Mode{ModeProduce, ModeConsume, ModeMix},
			Doc:      "Timeline of rate and mutable queue-parameter changes: '60s:rate=150k,60s:max_flush_wait=1ms'",
			typeName: "schedule", parse: parseScheduleValue,
			Apply: func(w *Workload, v spec.Value) { w.Schedule, _ = ParseSchedule(v.Text()) }},
		{Key: "workers", Kind: spec.KindInt, Default: "8",
			Doc:   "Concurrent client workers",
			Apply: func(w *Workload, v spec.Value) { w.Workers = v.Int() }},
		{Key: "batch", Kind: spec.KindInt, Default: "64",
			Doc:   "Messages per API call",
			Apply: func(w *Workload, v spec.Value) { w.Batch = v.Int() }},
		{Key: "keys", Kind: spec.KindInt, Modes: []Mode{ModeProduce, ModeMix}, Default: "0",
			Doc:   "Distinct key cardinality; 0 = unkeyed",
			Apply: func(w *Workload, v spec.Value) { w.Keys = v.Int() }},
		{Key: "preload", Kind: spec.KindBytes, Modes: []Mode{ModeConsume}, Default: "0",
			Doc:   "Bytes written before measurement (populate phase)",
			Apply: func(w *Workload, v spec.Value) { w.Preload = v.Bytes() }},
		{Key: "ack_rate", Kind: spec.KindFloat, Modes: []Mode{ModeConsume, ModeMix}, Default: "0.9",
			Doc:   "Fraction of task dequeues that Ack (rest Nack)",
			Apply: func(w *Workload, v spec.Value) { w.AckRate = v.Float() }},
		{Key: "crash_after_bytes", Kind: spec.KindBytes, Modes: []Mode{ModeRecovery},
			Doc:   "Bytes written before simulated crash",
			Apply: func(w *Workload, v spec.Value) { w.CrashAfterBytes = v.Bytes() }},
		{Key: "seed", Kind: spec.KindUint32, Default: "0",
			Doc:   "PRNG seed for payload generation and ack decisions",
			Apply: func(w *Workload, v spec.Value) { w.Seed = v.Uint32() }},
	}
	for i := range table {
		table[i].EnvName = "MIKYU_BENCH_" + strings.ToUpper(table[i].Key)
		table[i].FlagName = strings.ReplaceAll(table[i].Key, "_", "-")
	}
	return table
}

// Lookup finds a workload parameter by key.
func Lookup(key string) (Param, bool) {
	for _, p := range Table {
		if p.Key == key {
			return p, true
		}
	}
	return Param{}, false
}

// AppliesTo reports whether the row is meaningful in mode; an unscoped row applies everywhere.
func (p Param) AppliesTo(mode Mode) bool { return len(p.Modes) == 0 || slices.Contains(p.Modes, mode) }

// ScopeNames names the modes a row applies to, in table order.
func (p Param) ScopeNames() []string {
	names := make([]string, len(p.Modes))
	for i, m := range p.Modes {
		names[i] = string(m)
	}
	return names
}

// TypeName names the row's value syntax for help.
func (p Param) TypeName() string {
	if p.typeName != "" {
		return p.typeName
	}
	return p.Kind.String()
}

// Parse converts flag or env text into a Value of the row's kind.
func (p Param) Parse(text string) (spec.Value, error) {
	if p.parse != nil {
		return p.parse(text)
	}
	v, err := spec.ParseValue(p.Kind, text)
	if err != nil {
		return spec.Value{}, fmt.Errorf("%w: %s: %w", ErrUsage, p.Key, err)
	}
	return v, nil
}

// DefaultWorkload is the workload every row's Default describes; rows without one stay zero.
func DefaultWorkload() Workload {
	var w Workload
	for _, p := range Table {
		if p.Default == "" {
			continue
		}
		v, err := p.Parse(p.Default)
		if err != nil {
			panic("bench: unparseable default for " + p.Key)
		}
		p.Apply(&w, v)
	}
	return w
}

const (
	DefaultDuration = time.Minute
	DefaultByteCap  = 5 << 30
	// DefaultPreload backfills a reading mode's source queue so it can measure for the whole window.
	DefaultPreload = 5 << 30
)

// EnsureBound installs the defaults a bare run needs: a measure bound, and a backlog for a reading mode.
func (w *Workload) EnsureBound(mode Mode) {
	if mode == ModeRecovery {
		return
	}
	if w.Bytes == 0 && w.Duration == 0 && w.CrashAfterBytes == 0 {
		w.Duration = DefaultDuration
		w.Bytes = DefaultByteCap
	}
	if w.Preload == 0 && mode == ModeConsume {
		w.Preload = DefaultPreload
	}
}

// Validate checks the workload in isolation; the runner checks the rules that span it and the access.
func (w Workload) Validate() error {
	switch {
	case w.Kind != KindLog && w.Kind != KindTask:
		return errRule("kind", "one of log|task", w.Kind)
	case w.Queues < 1:
		return errRule("queues", "1 or greater", w.Queues)
	case w.MsgSize < 1:
		return errRule("msg_size", "1 or greater", w.MsgSize)
	case w.Workers < 1:
		return errRule("workers", "1 or greater", w.Workers)
	case w.Batch < 1:
		return errRule("batch", "1 or greater", w.Batch)
	case w.Keys < 0:
		return errRule("keys", "0 or greater", w.Keys)
	case w.Keys > 0 && w.Kind != KindLog:
		return errRule("keys", "0 for a task queue", w.Keys)
	case !(w.AckRate >= 0 && w.AckRate <= 1):
		return errRule("ack_rate", "between 0 and 1", w.AckRate)
	}
	if err := validateSchedule(w.Schedule); err != nil {
		return err
	}
	return w.validateBound()
}

// validateBound enforces one stopping condition: a byte budget, a duration, or a crash point.
func (w Workload) validateBound() error {
	if w.CrashAfterBytes > 0 {
		if w.Bytes > 0 || w.Duration > 0 {
			return fmt.Errorf("%w: crash_after_bytes replaces bytes and duration", ErrUsage)
		}
		return nil
	}
	if w.Bytes <= 0 && w.Duration <= 0 {
		return fmt.Errorf("%w: set at least one of bytes or duration", ErrUsage)
	}
	return nil
}

// OpenLoop reports whether the run paces its producers: a rate, or a schedule that sets one.
func (w Workload) OpenLoop() bool {
	return w.Rate > 0 || slices.ContainsFunc(w.Schedule, Step.isRate)
}

// View renders the workload into the envelope's shape.
func (w Workload) View() result.WorkloadView {
	view := result.WorkloadView{
		Kind:       w.Kind,
		Queues:     w.Queues,
		MsgSize:    w.MsgSize,
		Bytes:      w.Bytes,
		Duration:   w.Duration.String(),
		Rate:       w.Rate,
		Schedule:   scheduleView(w.Schedule),
		Workers:    w.Workers,
		Batch:      w.Batch,
		Keys:       w.Keys,
		Preload:    w.Preload,
		AckRate:    w.AckRate,
		CrashAfter: w.CrashAfterBytes,
		Seed:       w.Seed,
	}
	if w.Duration == 0 {
		view.Duration = ""
	}
	return view
}

// parseRateValue reads a rate row's text.
func parseRateValue(text string) (spec.Value, error) {
	n, err := parseRate(text)
	if err != nil {
		return spec.Value{}, err
	}
	return spec.NewInt(int(n)), nil
}

// parseScheduleValue checks a schedule row's text; Apply decodes it again from the same text.
func parseScheduleValue(text string) (spec.Value, error) {
	if _, err := ParseSchedule(text); err != nil {
		return spec.Value{}, err
	}
	return spec.NewString(text), nil
}
