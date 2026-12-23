package main

import (
	"math"
	"math/rand/v2"
	"time"
)

// Swarm size and coefficients, EXPERIMENT.md §7.1; FrameMQ does not state its own.
const (
	psoParticles = 6
	psoInertia   = 0.7
	psoCognitive = 1.5
	psoSocial    = 1.5
)

// Fitness weights, from FrameMQ §4.3: its latency weight, and its heaviest resource weight for commits.
const (
	weightLatency = 3.0
	weightCommits = 4.5
)

// targets are what the fitness compares a setting with, fixed before a tuner runs.
type targets struct {
	Latency time.Duration // L_t, the objective
	Commits float64       // C_t, the static default's commits per second at half capacity
}

// fitness is FrameMQ's weighted squared deviation from the targets; lower is better, and an interval that completed nothing is worst.
func (t targets) fitness(obs observation) float64 {
	if obs.Samples == 0 {
		return math.Inf(1)
	}
	latency := float64(obs.P99-t.Latency) / float64(t.Latency)
	commits := (obs.Commits - t.Commits) / t.Commits
	return weightLatency*latency*latency + weightCommits*commits*commits
}

// point is a position or velocity in the normalized search space.
type point [2]float64

// evaluation is one scored position.
type evaluation struct {
	at      point
	fitness float64
}

// particle is one member of the swarm and the evaluations it remembers, oldest first.
type particle struct {
	at, velocity point
	memory       []evaluation
}

// best returns the particle's best remembered evaluation.
func (p *particle) best() evaluation {
	b := p.memory[0]
	for _, e := range p.memory[1:] {
		if e.fitness < b.fitness {
			b = e
		}
	}
	return b
}

// swarm is a synchronous global-best PSO evaluated one particle at a time, because the live system holds one setting at a time.
type swarm struct {
	rng       *rand.Rand
	remember  int  // evaluations each particle remembers; 0 remembers all, as textbook PSO does
	random    bool // draw every new position uniformly instead of moving the swarm: random search on the same budget
	particles [psoParticles]particle
	next      int
}

// newSwarm scatters the particles uniformly, at rest.
func newSwarm(seed uint64, remember int) *swarm {
	s := &swarm{rng: rand.New(rand.NewPCG(seed, 0)), remember: remember}
	s.scatter()
	return s
}

// scatter starts the swarm over: every particle at a fresh uniform position, at rest, with nothing remembered.
func (s *swarm) scatter() {
	s.next = 0
	for i := range s.particles {
		s.particles[i] = particle{at: point{s.rng.Float64(), s.rng.Float64()}}
	}
}

// ask returns the position to evaluate next.
func (s *swarm) ask() point { return s.particles[s.next].at }

// tell scores the position ask returned, and moves the swarm once every particle has been scored.
func (s *swarm) tell(fitness float64) {
	p := &s.particles[s.next]
	p.memory = append(p.memory, evaluation{at: p.at, fitness: fitness})
	if s.remember > 0 && len(p.memory) > s.remember {
		p.memory = p.memory[1:]
	}
	if s.next++; s.next < len(s.particles) {
		return
	}
	s.next = 0
	if s.random {
		for i := range s.particles {
			s.particles[i].at = point{s.rng.Float64(), s.rng.Float64()}
		}
		return
	}
	global, _ := s.best()
	for i := range s.particles {
		s.particles[i].move(global.at, s.rng)
	}
}

// move applies one velocity update; a particle that reaches a bound stops there.
func (p *particle) move(global point, rng *rand.Rand) {
	own := p.best().at
	for d := range p.at {
		v := psoInertia*p.velocity[d] + psoCognitive*rng.Float64()*(own[d]-p.at[d]) + psoSocial*rng.Float64()*(global[d]-p.at[d])
		x := p.at[d] + v
		if x < 0 || x > 1 {
			x, v = min(max(x, 0), 1), 0
		}
		p.at[d], p.velocity[d] = x, v
	}
}

// reach pulls the next position to within one stride of from on each axis. The particle is then scored where it got to, and its velocity becomes the move it really made.
func (s *swarm) reach(from, stride point) {
	p := &s.particles[s.next]
	for d := range p.at {
		x := min(max(p.at[d], from[d]-stride[d], 0), from[d]+stride[d], 1)
		if len(p.memory) > 0 {
			p.velocity[d] += x - p.at[d]
		}
		p.at[d] = x
	}
}

// best returns the best evaluation the swarm remembers, or false before the first.
func (s *swarm) best() (evaluation, bool) {
	var out evaluation
	found := false
	for i := range s.particles {
		if len(s.particles[i].memory) == 0 {
			continue
		}
		if b := s.particles[i].best(); !found || b.fitness < out.fitness {
			out, found = b, true
		}
	}
	return out, found
}

// psoPolicy is arm GA: PSO over the whole range, never stopping. Arm GC caps every move of the live system at one local step per axis, and arm RS replaces the swarm's moves with random draws. Each particle is applied, given settle intervals, then scored on the next one.
type psoPolicy struct {
	name    string
	capped  bool // no applied setting is more than one step from the one before it, on either axis
	space   space
	targets targets
	swarm   *swarm
	settle  int
	waited  int
	applied bool
}

func (p *psoPolicy) Name() string { return p.name }

// Decide scores the applied particle once its dwell is over and applies the next one.
func (p *psoPolicy) Decide(obs observation) decision {
	d := decision{State: stateAdapt}
	if obs.Rows > 0 {
		switch {
		case !p.applied || obs.Current != p.candidate():
			d.Apply, d.Next, d.Reason = true, p.advance(obs.Current), "particle"
			p.applied, p.waited = true, 0
		case p.waited < p.settle:
			p.waited++
		default:
			d.Scored, d.Fitness = true, p.targets.fitness(obs)
			p.swarm.tell(d.Fitness)
			d.Apply, d.Next, d.Reason = true, p.advance(obs.Current), "particle"
			p.waited = 0
		}
	}
	if b, ok := p.swarm.best(); ok {
		d.Best = p.space.denormalize(b.at[0], b.at[1])
	}
	return d
}

// advance returns the setting to apply next, pulled within reach of the current one when moves are capped.
func (p *psoPolicy) advance(from setting) setting {
	if p.capped {
		x, y := p.space.normalize(from)
		p.swarm.reach(point{x, y}, p.space.stride())
	}
	return p.candidate()
}

// candidate is the setting of the particle under evaluation.
func (p *psoPolicy) candidate() setting {
	at := p.swarm.ask()
	return p.space.denormalize(at[0], at[1])
}

// triggeredPSO is arm GT: the same swarm over the same range, run only while the trigger says so. Each episode scatters a new swarm with one particle at the current setting, and ends by applying the best setting it scored.
type triggeredPSO struct {
	search psoPolicy
	trig   trigger
}

func (*triggeredPSO) Name() string { return "gt" }

// Decide lets the trigger choose between searching and holding.
func (p *triggeredPSO) Decide(obs observation) decision {
	was := p.trig.adapting
	now := p.trig.update(obs)
	if now && !was {
		p.search.swarm.scatter()
		x, y := p.search.space.normalize(obs.Current)
		p.search.swarm.particles[0].at = point{x, y}
		p.search.applied = false
	}
	if !now && !was {
		return decision{State: stateHold}
	}
	d := p.search.Decide(obs)
	if !now {
		d.State, d.Next, d.Reason = stateHold, d.Best, "best"
		d.Apply = d.Best != (setting{})
	}
	return d
}
