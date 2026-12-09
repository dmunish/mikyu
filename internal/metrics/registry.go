package metrics

import (
	"iter"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

// Scope is a named attachment point for instruments.
type Scope struct {
	name       string
	mu         sync.Mutex
	counters   map[string]*Counter
	gauges     map[string]*Gauge
	histograms map[string]*Histogram
}

// Registry owns every scope and the collector configuration.
type Registry struct {
	cfg    Config
	prefix string
	store  *scopeStore
}

// scopeStore holds the scopes every view of one registry shares.
type scopeStore struct {
	mu     sync.RWMutex
	scopes map[string]*Scope
}

// NewRegistry creates an empty registry.
func NewRegistry(cfg Config) *Registry {
	return &Registry{cfg: cfg, store: &scopeStore{scopes: make(map[string]*Scope)}}
}

// QueueScope names the scope that instruments one queue: its kind, a slash, and its name.
func QueueScope(kind, name string) string { return kind + "/" + name }

// SplitQueueScope parses a scope name built by QueueScope; ok is false for a non-queue scope.
func SplitQueueScope(scope string) (kind, name string, ok bool) {
	return strings.Cut(scope, "/")
}

// Labeled names one series of a labeled instrument: the name, then its label values in braces.
func Labeled(name string, values ...string) string {
	return name + "{" + strings.Join(values, ",") + "}"
}

// SplitLabeled parses a name built by Labeled; a plain name has no values.
func SplitLabeled(key string) (name string, values []string) {
	name, rest, ok := strings.Cut(key, "{")
	if !ok || !strings.HasSuffix(rest, "}") {
		return key, nil
	}
	return name, strings.Split(strings.TrimSuffix(rest, "}"), ",")
}

// Config returns the registry's configuration.
func (r *Registry) Config() Config { return r.cfg }

// Prefixed returns a view of the registry whose scope names are QueueScope(kind, name).
func (r *Registry) Prefixed(kind string) *Registry {
	if r == nil {
		return nil
	}
	return &Registry{cfg: r.cfg, prefix: kind + "/", store: r.store}
}

// Scope returns the named scope, creating it on first use.
func (r *Registry) Scope(name string) *Scope {
	name = r.prefix + name
	st := r.store
	st.mu.RLock()
	s := st.scopes[name]
	st.mu.RUnlock()
	if s != nil {
		return s
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if s = st.scopes[name]; s != nil {
		return s
	}
	s = &Scope{
		name:       name,
		counters:   make(map[string]*Counter),
		gauges:     make(map[string]*Gauge),
		histograms: make(map[string]*Histogram),
	}
	st.scopes[name] = s
	return s
}

// Drop forgets the named scope, so a deleted queue stops reporting.
func (r *Registry) Drop(name string) {
	st := r.store
	st.mu.Lock()
	delete(st.scopes, r.prefix+name)
	st.mu.Unlock()
}

// Scopes yields every scope in name order.
func (r *Registry) Scopes() iter.Seq[*Scope] {
	st := r.store
	st.mu.RLock()
	scopes := slices.Collect(maps.Values(st.scopes))
	st.mu.RUnlock()
	slices.SortFunc(scopes, func(a, b *Scope) int {
		return strings.Compare(a.name, b.name)
	})
	return slices.Values(scopes)
}

// Name returns the scope's name.
func (s *Scope) Name() string {
	if s == nil {
		return ""
	}
	return s.name
}

// Counter returns the named counter, creating it on first use.
func (s *Scope) Counter(name string) *Counter {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.counters[name]
	if c == nil {
		c = &Counter{}
		s.counters[name] = c
	}
	return c
}

// Gauge returns the named gauge, creating it on first use.
func (s *Scope) Gauge(name string) *Gauge {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.gauges[name]
	if g == nil {
		g = &Gauge{}
		s.gauges[name] = g
	}
	return g
}

// Histogram returns the named histogram, creating it with bounds on first use.
func (s *Scope) Histogram(name string, bounds []float64) *Histogram {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	h := s.histograms[name]
	if h == nil {
		h = NewHistogram(bounds)
		s.histograms[name] = h
	}
	return h
}

// read copies every instrument reading held by the scope.
func (s *Scope) read(now time.Time) (map[string]int64, map[string]int64, map[string]HistogramView) {
	s.mu.Lock()
	defer s.mu.Unlock()

	counters := make(map[string]int64, len(s.counters))
	gauges := make(map[string]int64, len(s.gauges))
	histograms := make(map[string]HistogramView, len(s.histograms))

	for name, c := range s.counters {
		counters[name] = c.Load()
	}
	for name, g := range s.gauges {
		gauges[name] = g.Load()
	}
	for name, h := range s.histograms {
		histograms[name] = h.View(now)
	}
	return counters, gauges, histograms
}
