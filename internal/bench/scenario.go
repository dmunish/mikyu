package bench

import (
	"fmt"

	"github.com/goccy/go-yaml"

	"github.com/dmunish/mikyu/internal/spec"
)

// DecodeWorkloadYAML parses a scenario's workload block into a Workload.
func DecodeWorkloadYAML(data []byte) (Workload, error) {
	var doc workloadDoc
	if err := yaml.UnmarshalWithOptions(data, &doc, yaml.DisallowUnknownField()); err != nil {
		return Workload{}, fmt.Errorf("%w: workload: %w", ErrUsage, err)
	}
	schedule, err := decodeSchedule(doc.Schedule)
	if err != nil {
		return Workload{}, err
	}
	var rate uint64
	if doc.Rate != nil {
		if rate, err = parseRate(scalarText(doc.Rate)); err != nil {
			return Workload{}, err
		}
	}
	return Workload{
		Kind:            doc.Kind,
		Queues:          doc.Queues,
		MsgSize:         doc.MsgSize,
		Bytes:           doc.Bytes,
		Duration:        doc.Duration.Duration(),
		Rate:            rate,
		Schedule:        schedule,
		Workers:         doc.Workers,
		Batch:           doc.Batch,
		Keys:            doc.Keys,
		Preload:         doc.Preload,
		AckRate:         doc.AckRate,
		CrashAfterBytes: doc.CrashAfterBytes,
		Seed:            doc.Seed,
	}, nil
}

// workloadDoc is the YAML shape of a scenario's workload block.
type workloadDoc struct {
	Kind            string           `yaml:"kind"`
	Queues          int              `yaml:"queues"`
	MsgSize         int              `yaml:"msg_size"`
	Bytes           int64            `yaml:"bytes"`
	Duration        spec.Duration    `yaml:"duration"`
	Rate            any              `yaml:"rate"`
	Schedule        []map[string]any `yaml:"schedule"`
	Workers         int              `yaml:"workers"`
	Batch           int              `yaml:"batch"`
	Keys            int              `yaml:"keys"`
	Preload         int64            `yaml:"preload"`
	AckRate         float64          `yaml:"ack_rate"`
	CrashAfterBytes int64            `yaml:"crash_after_bytes"`
	Seed            uint32           `yaml:"seed"`
}
