package bench

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/dmunish/mikyu"
	"github.com/dmunish/mikyu/internal/bench/result"
	"github.com/dmunish/mikyu/internal/spec"
)

// timeline applies a run's schedule across its measured window and records what happened.
type timeline struct {
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	events  []result.EventView
	skipped int
}

// startTimeline begins applying steps at their offsets from start; Stop ends it and returns its events.
func (r *runner) startTimeline(ctx context.Context, start time.Time) *timeline {
	ctx, cancel := context.WithCancel(ctx)
	t := &timeline{cancel: cancel, done: make(chan struct{})}
	steps := r.opts.Workload.Schedule
	go func() {
		defer close(t.done)
		for i, step := range steps {
			if !sleepUntil(ctx, start.Add(step.At)) {
				t.mu.Lock()
				t.skipped = len(steps) - i
				t.mu.Unlock()
				return
			}
			ev := r.applyStep(ctx, step)
			t.mu.Lock()
			t.events = append(t.events, ev)
			t.mu.Unlock()
		}
	}()
	return t
}

// Stop ends the timeline and returns the applied events and how many steps the run ended before.
func (t *timeline) Stop() ([]result.EventView, int) {
	t.cancel()
	<-t.done
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.events, t.skipped
}

// applyStep makes one scheduled change and records it on the series clock.
func (r *runner) applyStep(ctx context.Context, step Step) result.EventView {
	ev := result.EventView{At: step.At.String(), Key: step.Key, Value: step.Value}
	began := time.Now()
	ev.T = r.clock(began)
	if step.isRate() {
		r.pacer.setRate(step.rate())
		return ev
	}
	var errs []error
	for _, name := range r.queueNames {
		if err := r.client.UpdateQueue(ctx, name, patchOption(step)); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
	}
	ev.TookNS = time.Since(began).Nanoseconds()
	if err := errors.Join(errs...); err != nil {
		ev.Error = err.Error()
	}
	return ev
}

// patchOption carries one step's queue parameter as a sparse update.
func patchOption(step Step) mikyu.QueueOption {
	return func(dst *spec.Spec) { step.patch(dst) }
}

// sleepUntil waits for the deadline, reporting false when ctx ends first.
func sleepUntil(ctx context.Context, deadline time.Time) bool {
	wait := time.Until(deadline)
	if wait <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
