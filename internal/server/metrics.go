package server

import (
	"time"

	"github.com/dmunish/mikyu/internal/metrics"
	"github.com/dmunish/mikyu/internal/transport/protocol"
)

// opDurationBounds are latency buckets, in seconds, for wire operations.
var opDurationBounds = []float64{
	1e-6, 5e-6, 1e-5, 5e-5, 1e-4, 5e-4, 1e-3, 5e-3, 1e-2, 5e-2, 1e-1, 5e-1, 1,
}

// opLabels names every dispatched opcode the way metrics label it. The
// handshake's OpAuth is not dispatched; its failures count as auth_failures.
var opLabels = map[byte]string{
	protocol.OpCreate:        "create_queue",
	protocol.OpDelete:        "delete_queue",
	protocol.OpList:          "list_queues",
	protocol.OpUpdate:        "update_queue",
	protocol.OpDescribe:      "describe_queue",
	protocol.OpTruncate:      "truncate",
	protocol.OpMetrics:       "metrics",
	protocol.OpSchema:        "schema",
	protocol.OpShutdown:      "shutdown",
	protocol.OpLogs:          "logs",
	protocol.OpAppend:        "append",
	protocol.OpAppendBatch:   "append_batch",
	protocol.OpRead:          "read",
	protocol.OpReadBatch:     "read_batch",
	protocol.OpLastOffset:    "last_offset",
	protocol.OpMinOffset:     "min_offset",
	protocol.OpCommit:        "commit",
	protocol.OpCommitted:     "committed",
	protocol.OpFetch:         "fetch",
	protocol.OpEnqueue:       "enqueue",
	protocol.OpDequeue:       "dequeue",
	protocol.OpAck:           "ack",
	protocol.OpNack:          "nack",
	protocol.OpExtend:        "extend",
	protocol.OpArchive:       "archive",
	protocol.OpDeadLetters:   "dead_letters",
	protocol.OpDeadLetterAck: "dead_letter_ack",
}

// unknownOp labels an opcode the server does not dispatch.
const unknownOp = "unknown"

// opInstruments caches one op's call counter and latency histogram.
type opInstruments struct {
	label     string
	calls     *metrics.Counter
	durations *metrics.Histogram
}

// serverMetrics caches the server's instruments so dispatch avoids map lookups.
type serverMetrics struct {
	scope        *metrics.Scope
	connections  *metrics.Gauge
	rejected     *metrics.Counter
	authFailures *metrics.Counter
	ops          map[byte]opInstruments
	unknown      opInstruments
}

func newServerMetrics(scope *metrics.Scope) *serverMetrics {
	sm := &serverMetrics{
		scope:        scope,
		connections:  scope.Gauge(metrics.ServerConnections),
		rejected:     scope.Counter(metrics.ServerConnectionsRejected),
		authFailures: scope.Counter(metrics.ServerAuthFailures),
		ops:          make(map[byte]opInstruments, len(opLabels)),
		unknown:      newOpInstruments(scope, unknownOp),
	}
	for op, label := range opLabels {
		sm.ops[op] = newOpInstruments(scope, label)
	}
	return sm
}

func newOpInstruments(scope *metrics.Scope, label string) opInstruments {
	return opInstruments{
		label:     label,
		calls:     scope.Counter(metrics.Labeled(metrics.ServerOps, label)),
		durations: scope.Histogram(metrics.Labeled(metrics.ServerOpDuration, label), opDurationBounds),
	}
}

// instrumentsFor returns an op's instruments, folding undispatched opcodes into one series.
func (m *serverMetrics) instrumentsFor(op byte) opInstruments {
	if in, ok := m.ops[op]; ok {
		return in
	}
	return m.unknown
}

// recordOp counts one dispatched operation, its wire error if it failed, and its
// latency unless it long-polled: a parked call measures the client's wait, not the server.
func (s *Server) recordOp(op byte, start time.Time, respOp byte, respBody []byte, longPoll bool) {
	in := s.metrics.instrumentsFor(op)
	in.calls.Inc()
	if respOp == protocol.OpError {
		code, _ := protocol.DecodeError(respBody)
		s.metrics.scope.Counter(metrics.Labeled(metrics.ServerOpErrors, in.label, protocol.ErrCodeName(code))).Inc()
	}
	if !longPoll {
		in.durations.Observe(time.Since(start).Seconds())
	}
}

// longPolls reports whether a request may park server-side waiting for data.
func longPolls(op byte, body []byte) bool {
	switch op {
	case protocol.OpFetch:
		_, _, _, wait, err := protocol.DecodeFetch(protocol.NewReader(body))
		return err == nil && wait > 0
	case protocol.OpDequeue:
		_, timeout, err := protocol.DecodeTaskDequeue(protocol.NewReader(body))
		return err == nil && timeout > 0
	}
	return false
}
