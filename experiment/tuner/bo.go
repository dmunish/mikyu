package main

import (
	"math"
	"time"
)

// Gaussian process settings of arm SB, fitted to Phase 0 (experiment/analysis/gp.py), EXPERIMENT.md §7.5.
var (
	latencyModel = kernel{amp: 1, reach: 0.4, load: 1, noise: 0.1}
	commitModel  = kernel{amp: 1, reach: 0.4, load: 2, noise: 0.1}
)

const (
	boBeta = 2.0 // standard deviations a bound stands from the mean, as SafeOpt implementations commonly use
	boCap  = 4.0 // latency readings stop at this multiple of the objective, so one cliff visit does not bend the whole model
)

// kernel is a squared-exponential covariance over the search space and the offered load, in logs.
type kernel struct {
	amp   float64 // standard deviation of the modelled quantity
	reach float64 // length scale in the normalized search space
	load  float64 // length scale in log load
	noise float64 // standard deviation of one reading
}

// input is one point of a model: a position and the log of the load it was, or would be, held at.
type input struct {
	at   point
	load float64
}

// cov is the prior covariance of two inputs.
func (k kernel) cov(a, b input) float64 {
	dx, dy, dl := (a.at[0]-b.at[0])/k.reach, (a.at[1]-b.at[1])/k.reach, (a.load-b.load)/k.load
	return k.amp * k.amp * math.Exp(-(dx*dx+dy*dy+dl*dl)/2)
}

// posterior is what a zero-mean Gaussian process believes about a set of inputs after some readings.
type posterior struct {
	k      kernel
	at     []input
	mean   []float64
	sd     []float64
	whiten [][]float64 // per input, L⁻¹·k(readings, input), from which covariances follow
}

// condition fits the process to readings y at seen and evaluates it at every input of at.
func (k kernel) condition(seen []input, y []float64, at []input) posterior {
	n := len(seen)
	l := make([][]float64, n)
	for i := range l {
		l[i] = make([]float64, i+1)
		for j := range l[i] {
			sum := k.cov(seen[i], seen[j])
			if i == j {
				sum += k.noise * k.noise
			}
			for m := range j {
				sum -= l[i][m] * l[j][m]
			}
			if i == j {
				l[i][i] = math.Sqrt(sum)
			} else {
				l[i][j] = sum / l[j][j]
			}
		}
	}
	solve := func(b []float64) []float64 {
		for i := range b {
			for j := range i {
				b[i] -= l[i][j] * b[j]
			}
			b[i] /= l[i][i]
		}
		return b
	}
	z := solve(append([]float64(nil), y...))
	p := posterior{k: k, at: at, mean: make([]float64, len(at)), sd: make([]float64, len(at)), whiten: make([][]float64, len(at))}
	for i, x := range at {
		c := make([]float64, n)
		for j := range c {
			c[j] = k.cov(seen[j], x)
		}
		solve(c)
		variance := k.cov(x, x)
		for j := range c {
			p.mean[i] += c[j] * z[j]
			variance -= c[j] * c[j]
		}
		p.sd[i], p.whiten[i] = math.Sqrt(max(variance, 0)), c
	}
	return p
}

// lower and upper bound input i's value.
func (p posterior) lower(i int) float64 { return p.mean[i] - boBeta*p.sd[i] }
func (p posterior) upper(i int) float64 { return p.mean[i] + boBeta*p.sd[i] }

// upperAfter is input x's upper bound if input s were next read at its own lower bound.
func (p posterior) upperAfter(x, s int) float64 {
	cov := p.k.cov(p.at[x], p.at[s])
	for j := range p.whiten[x] {
		cov -= p.whiten[x][j] * p.whiten[s][j]
	}
	gain := cov / (p.sd[s]*p.sd[s] + p.k.noise*p.k.noise)
	return p.mean[x] - gain*boBeta*p.sd[s] + boBeta*math.Sqrt(max(p.sd[x]*p.sd[x]-gain*cov, 0))
}

// safeBO is arm SB: SafeOpt with the latency objective as a constraint and commits as the cost, with the offered load as context. It never stops, like the other always-on arms.
type safeBO struct {
	space     space
	objective time.Duration
	settle    int

	lattice []setting
	cells   []point
	index   map[setting]int

	seen    []input
	latency []float64 // ln(p99 / objective), capped
	commits []float64 // ln(commits per second / the first reading)
	unit    float64   // the first commits reading

	want   int
	best   int // -1 before the first score
	waited int
}

func newSafeBO(sp space, objective time.Duration, settle int) *safeBO {
	return &safeBO{space: sp, objective: objective, settle: settle, best: -1}
}

func (*safeBO) Name() string { return "sb" }

// Decide scores the held setting once its dwell is over and asks the models for the next one.
func (b *safeBO) Decide(obs observation) decision {
	d := decision{State: stateAdapt}
	switch {
	case obs.Rows == 0:
	case b.lattice == nil:
		b.lay(obs.Current)
	case obs.Current != b.lattice[b.want]:
		d.Apply, d.Next, d.Reason = true, b.lattice[b.want], "retry"
		b.waited = 0
	case b.waited < b.settle:
		b.waited++
	default:
		b.read(obs)
		next, reason := b.choose(logLoad(obs))
		if next != b.want {
			b.want, b.waited = next, 0
			d.Apply, d.Next, d.Reason = true, b.lattice[next], reason
		}
	}
	if b.best >= 0 {
		d.Best = b.lattice[b.best]
	}
	return d
}

// lay builds the candidates: every setting a whole number of ×√2 steps from the starting one, inside the box.
func (b *safeBO) lay(start setting) {
	x, y := b.space.normalize(start)
	h := b.space.stride()
	b.index = map[setting]int{}
	const slack = 1e-9
	for i := -math.Floor((x + slack) / h[0]); x+i*h[0] <= 1+slack; i++ {
		for j := -math.Floor((y + slack) / h[1]); y+j*h[1] <= 1+slack; j++ {
			at := point{x + i*h[0], y + j*h[1]}
			s := b.space.denormalize(at[0], at[1])
			if i == 0 && j == 0 {
				s, b.want = start, len(b.lattice)
			}
			b.index[s] = len(b.lattice)
			b.lattice, b.cells = append(b.lattice, s), append(b.cells, at)
		}
	}
}

// logLoad is the context: the log of the offered load, 0 in a closed loop.
func logLoad(obs observation) float64 {
	if obs.Offered <= 0 {
		return 0
	}
	return math.Log(obs.Offered)
}

// read adds one interval at the held setting. An interval that completed nothing, or fell behind its load, reads as the cap.
func (b *safeBO) read(obs observation) {
	latency := math.Log(boCap)
	if obs.Samples > 0 && obs.P99 > 0 && obs.delivers() {
		latency = min(latency, math.Log(float64(obs.P99)/float64(b.objective)))
	}
	commits := max(obs.Commits, 1)
	if b.unit == 0 {
		b.unit = commits
	}
	b.seen = append(b.seen, input{at: b.cells[b.want], load: logLoad(obs)})
	b.latency, b.commits = append(b.latency, latency), append(b.commits, math.Log(commits/b.unit))
}

// choose returns the next setting to hold at this load. Among settings whose upper latency bound meets the objective, it takes the least certain one that could be the cheapest, or whose reading could prove another setting safe. With nothing known to be safe, it takes the neighbour that could be fastest.
func (b *safeBO) choose(load float64) (int, string) {
	at := make([]input, len(b.cells))
	for i, c := range b.cells {
		at[i] = input{at: c, load: load}
	}
	lat, cost := latencyModel.condition(b.seen, b.latency, at), commitModel.condition(b.seen, b.commits, at)
	var safe, unsafe []int
	for i := range at {
		if lat.upper(i) <= 0 {
			safe = append(safe, i)
		} else {
			unsafe = append(unsafe, i)
		}
	}
	if len(safe) == 0 {
		return b.recover(lat), "recover"
	}
	ceiling := math.Inf(1)
	b.best = safe[0]
	for _, i := range safe {
		ceiling = min(ceiling, cost.upper(i))
		if cost.mean[i] < cost.mean[b.best] {
			b.best = i
		}
	}
	next, widest, reason := b.best, 0.0, "cheapest"
	for _, i := range safe {
		width := max(lat.sd[i]/latencyModel.amp, cost.sd[i]/commitModel.amp)
		if width <= widest {
			continue
		}
		if cost.lower(i) <= ceiling {
			next, widest, reason = i, width, "cheapest"
			continue
		}
		for _, x := range unsafe {
			if lat.upperAfter(x, i) <= 0 {
				next, widest, reason = i, width, "expand"
				break
			}
		}
	}
	return next, reason
}

// recover picks the setting with the lowest latency bound among the held one and its neighbours, a shorter wait first on a tie, and notes the fastest one tried as the best known.
func (b *safeBO) recover(lat posterior) int {
	h := b.space.stride()
	next := b.want
	for i, c := range b.cells {
		dx, dy := math.Abs(c[0]-b.cells[b.want][0]), math.Abs(c[1]-b.cells[b.want][1])
		if dx < 1.5*h[0] && dy < 1.5*h[1] && (lat.lower(i) < lat.lower(next)-1e-9) {
			next = i
		}
	}
	b.best = b.want
	for _, s := range b.seen {
		if i := b.index[b.space.denormalize(s.at[0], s.at[1])]; lat.mean[i] < lat.mean[b.best] {
			b.best = i
		}
	}
	return next
}
