package main

import (
	"math"
	"time"
)

// scoreIntervals is how many settled intervals judge a local move: the smoothed signal's window, because one interval is noisier than one step's effect.
const scoreIntervals = 3

// The two axes a local tuner steps along.
const (
	axisWait = iota
	axisBytes
)

// The two reasons for a local move, which index the climber's record of what helped.
const (
	faster  = iota // lower p99
	cheaper        // fewer commits
)

// step moves s by ×√2 or ÷√2 along one axis, and reports false when the bound leaves nowhere to go.
func (sp space) step(s setting, axis int, up bool) (setting, bool) {
	factor := math.Sqrt2
	if !up {
		factor = 1 / math.Sqrt2
	}
	to := s
	if axis == axisWait {
		to.Wait = time.Duration(float64(s.Wait) * factor)
	} else {
		to.Bytes = int64(float64(s.Bytes) * factor)
	}
	to = sp.denormalize(sp.normalize(to))
	if axis == axisWait {
		to.Bytes = s.Bytes
	} else {
		to.Wait = s.Wait
	}
	return to, to != s
}

// score is what the settled intervals at one setting showed.
type score struct {
	P99       time.Duration
	Delivered float64 // mean share of the offered load; 1 when nothing was offered
	Commits   float64 // mean commits per second
}

// delivers reports whether the setting carried the load.
func (s score) delivers() bool { return s.Delivered >= deliveredMin }

// better compares two settings: by p99 when both carry the load, else by the share delivered, because a growing backlog raises p99 whatever the setting.
func (s score) better(than score) bool {
	if s.delivers() && than.delivers() {
		return s.P99 < than.P99
	}
	return s.Delivered > than.Delivered
}

// trial is a move under judgement, always one step from the last good setting.
type trial struct {
	goal, axis int
	up         bool
}

// climber is the local search arms LA and LT share, EXPERIMENT.md §7.2: one step at a time from the last good setting, kept if it helped and undone if not.
type climber struct {
	space     space
	objective time.Duration
	settle    int
	cheapest  setting // cheaper moves stop here on either axis; zero is the box

	good      setting // last good setting; every trial starts here
	goodScore score
	trial     *trial  // nil while at good
	want      setting // the setting last asked for
	reversed  bool    // the trial is the second try on its axis, in the other direction
	up        [2]bool // per axis, the direction that last lowered p99
	gain      [2][2]float64
	tried     [2][2]bool
	last      int // axis of the last move

	waited int
	sum    score
	n      int
}

// start takes the current setting as good.
func (c *climber) start(at setting, s score) {
	c.good, c.goodScore, c.want, c.trial, c.reversed = at, s, at, nil, false
	c.dwell()
}

// forget drops what earlier moves taught, which may not hold under a new load. The wait axis then goes first, downwards, as the Phase 0 map suggests.
func (c *climber) forget() {
	c.up, c.gain, c.tried, c.last = [2]bool{}, [2][2]float64{}, [2][2]bool{}, axisBytes
}

// dwell starts timing a new setting.
func (c *climber) dwell() { c.waited, c.n, c.sum = 0, 0, score{} }

// met reports whether an interval, on the smoothed signal, meets the objective and carries the load.
func (c *climber) met(obs observation) bool {
	return obs.Samples > 0 && obs.Signal <= c.objective && obs.delivers()
}

// observe folds in one interval at the wanted setting and reports whether it can be judged now. A cheaper trial that misses the objective, or any trial that stops carrying the load, is judged at once.
func (c *climber) observe(obs observation) bool {
	if c.waited++; c.waited <= c.settle {
		return false
	}
	c.n++
	c.sum.Delivered += obs.share()
	c.sum.Commits += obs.Commits
	if c.trial != nil && (c.trial.goal == cheaper && !c.met(obs) || c.goodScore.delivers() && !obs.delivers()) {
		return true
	}
	return c.n >= scoreIntervals
}

// result is the score of the dwell so far.
func (c *climber) result(obs observation) score {
	return score{P99: obs.Signal, Delivered: c.sum.Delivered / float64(c.n), Commits: c.sum.Commits / float64(c.n)}
}

// advance judges the finished dwell, then asks for the next setting: faster while the objective is missed, cheaper when it is met and relax allows it.
func (c *climber) advance(obs observation, relax bool) (setting, string) {
	got, met := c.result(obs), c.met(obs)
	if t := c.trial; t != nil {
		kept := met || t.goal == faster && got.better(c.goodScore)
		c.record(*t, got, kept)
		if !kept {
			return c.reject(*t)
		}
		if t.goal == faster {
			c.up[t.axis] = t.up
		}
	}
	c.good, c.goodScore, c.trial, c.reversed = c.want, got, nil, false
	switch {
	case !met:
		return c.propose(faster)
	case relax:
		return c.propose(cheaper)
	}
	c.dwell()
	return c.good, "keep"
}

// record notes how much a move helped; a rejected one counts as harm.
func (c *climber) record(t trial, got score, kept bool) {
	c.tried[t.goal][t.axis] = true
	switch {
	case !kept:
		c.gain[t.goal][t.axis] = -1
	case t.goal == faster && !(got.delivers() && c.goodScore.delivers()):
		c.gain[t.goal][t.axis] = got.Delivered - c.goodScore.Delivered
	case t.goal == faster && c.goodScore.P99 > 0:
		c.gain[t.goal][t.axis] = 1 - float64(got.P99)/float64(c.goodScore.P99)
	case t.goal == cheaper && c.goodScore.Commits > 0:
		c.gain[t.goal][t.axis] = 1 - got.Commits/c.goodScore.Commits
	}
}

// reject undoes a move. The first failure on an axis while looking for a faster setting tries the other direction; the second goes back to the last good setting.
func (c *climber) reject(t trial) (setting, string) {
	if t.goal == faster && !c.reversed {
		if to, ok := c.space.step(c.good, t.axis, !t.up); ok {
			c.reversed = true
			return c.try(trial{goal: faster, axis: t.axis, up: !t.up}, to), "reverse"
		}
	}
	return c.revert()
}

// revert goes back to the last good setting and times it afresh, because its old score may be from another load.
func (c *climber) revert() (setting, string) {
	c.trial, c.reversed, c.want = nil, false, c.good
	c.dwell()
	return c.good, "revert"
}

// try starts a move from the last good setting.
func (c *climber) try(t trial, to setting) setting {
	c.trial, c.want, c.last = &t, to, t.axis
	c.dwell()
	return to
}

// propose picks the axis whose last move helped the goal most: the wait axis when neither has a record, the other axis on a tie.
func (c *climber) propose(goal int) (setting, string) {
	other := 1 - c.last
	order := [2]int{other, c.last}
	switch {
	case !c.tried[goal][axisWait] && !c.tried[goal][axisBytes]:
		order = [2]int{axisWait, axisBytes}
	case c.gain[goal][c.last] > c.gain[goal][other]:
		order = [2]int{c.last, other}
	}
	for _, axis := range order {
		up := goal == cheaper || c.up[axis]
		to, ok := c.space.step(c.good, axis, up)
		if goal == cheaper && c.cheapest != (setting{}) {
			ok = ok && to.Wait <= max(c.cheapest.Wait, c.good.Wait) && to.Bytes <= max(c.cheapest.Bytes, c.good.Bytes)
		}
		if ok {
			return c.try(trial{goal: goal, axis: axis, up: up}, to), [...]string{"faster", "cheaper"}[goal]
		}
	}
	c.dwell()
	return c.good, "bound"
}

// alwaysLocal is arm LA: the local search with no trigger, always trying a cheaper setting when the objective is met and a faster one when it is not.
type alwaysLocal struct {
	climb   climber
	started bool
}

func (*alwaysLocal) Name() string { return "la" }

// Decide runs one interval of the search.
func (p *alwaysLocal) Decide(obs observation) decision {
	d := decision{State: stateAdapt}
	if obs.Rows > 0 {
		switch {
		case !p.started:
			p.climb.forget()
			p.climb.start(obs.Current, score{})
			p.started = true
		case obs.Current != p.climb.want:
			d.Apply, d.Next, d.Reason = true, p.climb.want, "retry"
			p.climb.dwell()
		case p.climb.observe(obs):
			d.Next, d.Reason = p.climb.advance(obs, true)
			d.Apply = d.Next != obs.Current
		}
	}
	d.Best = p.climb.good
	return d
}

// Relax path of LT, EXPERIMENT.md §7.3.
const (
	relaxAfter  = 15  // intervals held before a cheaper step: 30 s
	relaxMargin = 0.9 // share of the objective their median p99 must stay below
	stateHold   = "hold"
	stateRelax  = "relax"
)

// triggeredLocal is arm LT: the local search runs only while the trigger says so. A long comfortable hold tries one cheaper step, but never past the setting the tuner was given, because a quiet load cannot show what a cheaper one does under a heavy load.
type triggeredLocal struct {
	climb climber
	trig  trigger
	held  []time.Duration // p99 of the latest intervals held at this setting
	mute  int             // intervals before the trigger counts again after a failed cheaper step
}

func (*triggeredLocal) Name() string { return "lt" }

// Decide lets the trigger choose between searching and holding. A cheaper step has its own check, so the trigger waits until that is over.
func (p *triggeredLocal) Decide(obs observation) decision {
	c := &p.climb
	if obs.Rows == 0 {
		return p.report(obs, decision{})
	}
	if c.cheapest == (setting{}) {
		c.cheapest = obs.Current
	}
	was := p.trig.adapting
	if !was && c.trial != nil {
		return p.report(obs, p.search(obs))
	}
	if p.mute > 0 {
		p.mute--
		return p.report(obs, decision{})
	}
	var d decision
	switch now := p.trig.update(obs); {
	case now && was:
		d = p.search(obs)
	case now:
		c.forget()
		c.start(obs.Current, obs.score())
		d.Next, d.Reason = c.propose(faster)
	case was:
		c.start(obs.Current, obs.score())
		p.held = nil
	case p.comfortable(obs):
		c.start(obs.Current, obs.score())
		d.Next, d.Reason = c.propose(cheaper)
		p.held = nil
	}
	return p.report(obs, d)
}

// search runs one interval of the climb.
func (p *triggeredLocal) search(obs observation) (d decision) {
	c := &p.climb
	switch {
	case obs.Current != c.want:
		d.Next, d.Reason = c.want, "retry"
		c.dwell()
	case c.observe(obs):
		d.Next, d.Reason = c.advance(obs, false)
		if d.Reason == "revert" && !p.trig.adapting {
			p.mute, p.trig.streak = c.settle, 0
		}
	}
	return d
}

// report labels a decision with the state it leaves the tuner in.
func (p *triggeredLocal) report(obs observation, d decision) decision {
	switch {
	case p.trig.adapting:
		d.State = stateAdapt
	case p.climb.trial != nil:
		d.State = stateRelax
	default:
		d.State = stateHold
	}
	d.Apply = d.Reason != "" && d.Next != obs.Current
	d.Best = p.climb.good
	return d
}

// comfortable records a held interval and reports whether the last relaxAfter of them leave room for a cheaper setting.
func (p *triggeredLocal) comfortable(obs observation) bool {
	if obs.Samples == 0 {
		p.held = nil
		return false
	}
	p.held = append(p.held, obs.P99)
	if len(p.held) < relaxAfter {
		return false
	}
	p.held = p.held[len(p.held)-relaxAfter:]
	return float64(median(p.held)) < relaxMargin*float64(p.climb.objective)
}
