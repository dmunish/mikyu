package bench

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dmunish/mikyu/internal/bench/result"
	"github.com/dmunish/mikyu/internal/spec"
)

// stepRate is the schedule key that changes the offered rate; every other key is a mutable queue parameter.
const stepRate = "rate"

// Step is one point on a run's timeline: At into the measured window, Key takes Value.
type Step struct {
	At    time.Duration
	Key   string
	Value string
}

// isRate reports whether the step changes the offered rate rather than a queue parameter.
func (s Step) isRate() bool { return s.Key == stepRate }

// rate returns the step's rate; the schedule was validated, so the text parses.
func (s Step) rate() uint64 {
	n, _ := parseRate(s.Value)
	return n
}

// patch writes the step's queue parameter into dst; the schedule was validated, so the key and value resolve.
func (s Step) patch(dst *spec.Spec) {
	p, _ := spec.Lookup(s.Key)
	v, _ := p.Parse(s.Value)
	p.Apply(dst, v)
}

// validate checks that the step names the rate or a mutable queue parameter, with a value that parses.
func (s Step) validate() error {
	if s.At < 0 {
		return errRule("schedule", "non-negative times", s.At)
	}
	if s.isRate() {
		_, err := parseRate(s.Value)
		return err
	}
	p, ok := spec.Lookup(s.Key)
	if !ok || p.Layer != spec.LayerSpec {
		return fmt.Errorf("%w: schedule key %q is neither rate nor a queue parameter", ErrUsage, s.Key)
	}
	if p.Mutability != spec.MutMutable {
		return fmt.Errorf("%w: schedule key %q is fixed at queue creation; compare it across runs instead", ErrUsage, s.Key)
	}
	if _, err := p.Parse(s.Value); err != nil {
		return fmt.Errorf("%w: schedule %s=%q: %w", ErrUsage, s.Key, s.Value, err)
	}
	return nil
}

// validateSchedule checks every step and requires times that never go backwards.
func validateSchedule(steps []Step) error {
	for i, s := range steps {
		if err := s.validate(); err != nil {
			return err
		}
		if i > 0 && s.At < steps[i-1].At {
			return errRule("schedule", "times in order", s.At)
		}
	}
	return nil
}

// ParseSchedule reads "60s:rate=150k,60s:max_flush_wait=1ms" into steps; repeat a time to change several keys at once.
func ParseSchedule(text string) ([]Step, error) {
	var steps []Step
	for entry := range strings.SplitSeq(text, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		at, assign, ok := strings.Cut(entry, ":")
		if !ok {
			return nil, fmt.Errorf("%w: schedule entry %q is not time:key=value", ErrUsage, entry)
		}
		key, value, ok := strings.Cut(assign, "=")
		if !ok {
			return nil, fmt.Errorf("%w: schedule entry %q is not time:key=value", ErrUsage, entry)
		}
		offset, err := time.ParseDuration(strings.TrimSpace(at))
		if err != nil {
			return nil, fmt.Errorf("%w: schedule time %q: %w", ErrUsage, at, err)
		}
		steps = append(steps, Step{At: offset, Key: strings.TrimSpace(key), Value: strings.TrimSpace(value)})
	}
	if err := validateSchedule(steps); err != nil {
		return nil, err
	}
	return steps, nil
}

// decodeSchedule reads the scenario form, one map per point: "- at: 60s" plus the keys that change there.
func decodeSchedule(points []map[string]any) ([]Step, error) {
	var steps []Step
	for _, point := range points {
		rawAt, ok := point["at"]
		if !ok {
			return nil, fmt.Errorf("%w: every schedule point needs an at: time", ErrUsage)
		}
		at, err := time.ParseDuration(scalarText(rawAt))
		if err != nil {
			return nil, fmt.Errorf("%w: schedule time %v: %w", ErrUsage, rawAt, err)
		}
		if len(point) == 1 {
			return nil, fmt.Errorf("%w: schedule point at %s changes nothing", ErrUsage, at)
		}
		// A point's keys are applied rate first, then in key order, so a run is reproducible.
		keys := slices.SortedFunc(maps.Keys(point), func(a, b string) int {
			return cmp.Or(cmpBool(a != stepRate, b != stepRate), cmp.Compare(a, b))
		})
		for _, key := range keys {
			if key == "at" {
				continue
			}
			steps = append(steps, Step{At: at, Key: key, Value: scalarText(point[key])})
		}
	}
	if err := validateSchedule(steps); err != nil {
		return nil, err
	}
	return steps, nil
}

// cmpBool orders false before true.
func cmpBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return 1
	default:
		return -1
	}
}

// scalarText renders a decoded YAML scalar as the text a flag would carry.
func scalarText(v any) string {
	switch v := v.(type) {
	case string:
		return strings.TrimSpace(v)
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return fmt.Sprint(v)
	}
}

// scheduleView renders the steps as the envelope records them.
func scheduleView(steps []Step) []result.StepView {
	if len(steps) == 0 {
		return nil
	}
	out := make([]result.StepView, len(steps))
	for i, s := range steps {
		out[i] = result.StepView{At: s.At.String(), Key: s.Key, Value: s.Value}
	}
	return out
}

// rateSuffixes are the abbreviations a rate may carry; a bare number is messages per second.
var rateSuffixes = [...]struct {
	suffix string
	scale  float64
}{
	{"k", 1e3},
	{"M", 1e6},
	{"G", 1e9},
}

// parseRate reads "100000", "100k", or "1.5M" as messages per second.
func parseRate(text string) (uint64, error) {
	s := strings.TrimSpace(text)
	scale := 1.0
	for _, u := range rateSuffixes {
		if head, ok := strings.CutSuffix(s, u.suffix); ok {
			s, scale = head, u.scale
			break
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || f < 0 || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("%w: rate %q is not a non-negative message rate", ErrUsage, text)
	}
	return uint64(f * scale), nil
}
