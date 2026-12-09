package bench

import (
	"testing"
	"time"

	"github.com/dmunish/mikyu/internal/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseSchedule(t *testing.T) {
	steps, err := ParseSchedule("0s:rate=40k, 60s:rate=150k,60s:max_flush_wait=1ms,1m30s:max_flush_bytes=256KiB")
	require.NoError(t, err)
	assert.Equal(t, []Step{
		{At: 0, Key: "rate", Value: "40k"},
		{At: time.Minute, Key: "rate", Value: "150k"},
		{At: time.Minute, Key: "max_flush_wait", Value: "1ms"},
		{At: 90 * time.Second, Key: "max_flush_bytes", Value: "256KiB"},
	}, steps)
}

func TestParseScheduleRejects(t *testing.T) {
	cases := map[string]string{
		"no time":         "rate=10",
		"no assignment":   "1s:rate",
		"bad time":        "soon:rate=10",
		"bad rate":        "1s:rate=fast",
		"negative rate":   "1s:rate=-5",
		"unknown key":     "1s:speed=10",
		"session key":     "1s:max_connections=4",
		"create-only key": "1s:max_segment=1MiB",
		"bad value":       "1s:max_flush_wait=soon",
		"backwards":       "2s:rate=10,1s:rate=20",
		"negative time":   "-1s:rate=10",
		"infinite rate":   "1s:rate=Inf",
		"not a number":    "1s:rate=NaN",
	}
	for name, text := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseSchedule(text)
			require.ErrorIs(t, err, ErrUsage)
		})
	}
}

func TestDecodeScheduleYAMLMatchesTheFlagForm(t *testing.T) {
	doc := []byte(`
kind: log
queues: 1
msg_size: 1024
workers: 8
batch: 64
duration: 3m
rate: 40k
schedule:
  - at: 60s
    max_flush_wait: 1ms
    rate: 150000
  - at: 90s
    rate: 1.5k
`)
	w, err := DecodeWorkloadYAML(doc)
	require.NoError(t, err)
	assert.Equal(t, uint64(40_000), w.Rate)
	assert.Equal(t, []Step{
		{At: time.Minute, Key: "rate", Value: "150000"},
		{At: time.Minute, Key: "max_flush_wait", Value: "1ms"},
		{At: 90 * time.Second, Key: "rate", Value: "1.5k"},
	}, w.Schedule, "a point applies its rate first, then its keys in order")
	assert.True(t, w.OpenLoop())
}

func TestDecodeScheduleYAMLRejects(t *testing.T) {
	for name, doc := range map[string]string{
		"no at":         "schedule:\n  - rate: 10\n",
		"empty point":   "schedule:\n  - at: 1s\n",
		"bad at":        "schedule:\n  - at: soon\n    rate: 10\n",
		"create-only":   "schedule:\n  - at: 1s\n    durability: async\n",
		"bad scalar":    "rate: fast\n",
		"unknown field": "rate_schedule: []\n",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := DecodeWorkloadYAML([]byte(doc))
			require.ErrorIs(t, err, ErrUsage)
		})
	}
}

func TestParseRate(t *testing.T) {
	for text, want := range map[string]uint64{
		"4": 4, "1.5k": 1500, "2M": 2_000_000, "3G": 3_000_000_000, " 10k ": 10_000, "0": 0,
	} {
		got, err := parseRate(text)
		require.NoError(t, err, text)
		assert.Equal(t, want, got, text)
	}
	for _, text := range []string{"", "k", "fast", "-1", "1x"} {
		_, err := parseRate(text)
		require.ErrorIs(t, err, ErrUsage, text)
	}
}

func TestRateRowAcceptsSuffixes(t *testing.T) {
	p, ok := Lookup("rate")
	require.True(t, ok)
	v, err := p.Parse("2.5k")
	require.NoError(t, err)
	var w Workload
	p.Apply(&w, v)
	assert.Equal(t, uint64(2500), w.Rate)
	assert.Equal(t, "rate", p.TypeName())

	_, err = p.Parse("lots")
	require.ErrorIs(t, err, ErrUsage)
}

func TestScheduleRowValidatesWhenParsed(t *testing.T) {
	p, ok := Lookup("schedule")
	require.True(t, ok)
	_, err := p.Parse("1s:durability=async")
	require.ErrorIs(t, err, ErrUsage, "a bad schedule fails at the flag, not mid-run")
	assert.Equal(t, "schedule", p.TypeName())

	queues, _ := Lookup("queues")
	assert.Equal(t, "int", queues.TypeName())
}

func TestOpenLoop(t *testing.T) {
	assert.False(t, Workload{}.OpenLoop())
	assert.True(t, Workload{Rate: 1}.OpenLoop())
	assert.False(t, Workload{Schedule: []Step{{Key: "max_cache", Value: "1MiB"}}}.OpenLoop(), "a knob change alone paces nothing")
	assert.True(t, Workload{Schedule: []Step{{At: time.Second, Key: "rate", Value: "10"}}}.OpenLoop(), "a rate that starts later still paces")
}

func TestStepPatch(t *testing.T) {
	var s spec.Spec
	Step{Key: "max_flush_wait", Value: "2ms"}.patch(&s)
	Step{Key: "max_cache", Value: "64MiB"}.patch(&s)
	require.NotNil(t, s.Flush.MaxWait)
	assert.Equal(t, 2*time.Millisecond, s.Flush.MaxWait.Duration())
	require.NotNil(t, s.Storage.MaxCache)
	assert.Equal(t, int64(64<<20), *s.Storage.MaxCache)
	assert.Nil(t, s.Flush.MaxBytes, "a step touches only its own key")
}

func TestValidateScheduledSpecsCatchesAnInvalidSpec(t *testing.T) {
	opts := Options{Spec: DefaultSpec()}
	opts.Workload.Schedule = []Step{{At: time.Second, Key: "max_flush_bytes", Value: "1MiB"}}
	require.NoError(t, validateScheduledSpecs(opts))

	opts.Workload.Schedule = []Step{{At: time.Second, Key: "max_cache", Value: "1"}}
	require.ErrorIs(t, validateScheduledSpecs(opts), ErrUsage, "the spec the step leads to must be valid")
}

func TestValidateModeScopesTheSchedule(t *testing.T) {
	rateLater := []Step{{At: time.Second, Key: "rate", Value: "10"}}
	knob := []Step{{At: time.Second, Key: "max_cache", Value: "64MiB"}}

	require.ErrorIs(t, validateMode(Options{Mode: ModeConsume, Workload: Workload{Schedule: rateLater}}), ErrUsage)
	require.NoError(t, validateMode(Options{Mode: ModeConsume, Workload: Workload{Schedule: knob}}))
	require.NoError(t, validateMode(Options{Mode: ModeMix, Workload: Workload{Schedule: rateLater}}))
	require.ErrorIs(t, validateMode(Options{Mode: ModeRecovery, Access: AccessEmbedded, Workload: Workload{Queues: 1, Schedule: knob}}), ErrUsage)
}
