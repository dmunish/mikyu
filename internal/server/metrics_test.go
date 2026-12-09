package server

import (
	"bufio"
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dmunish/mikyu/internal/metrics"
	"github.com/dmunish/mikyu/internal/node"
	"github.com/dmunish/mikyu/internal/spec"
	"github.com/dmunish/mikyu/internal/transport/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestServerOpCounters(t *testing.T) {
	testWithTimeout(t, 5*time.Second)
	dir := t.TempDir()
	n, release, err := node.Acquire(dir, spec.Spec{}, node.WithMetrics(node.MetricsConfig{
		Enabled: true, Interval: time.Hour, History: 2, Histograms: true,
	}))
	require.NoError(t, err)
	defer func() { _ = release() }()

	srv := New(n)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv.listener = ln
	go srv.Serve(ln)
	defer srv.Stop()

	conn, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	defer conn.Close()

	r := bufio.NewReader(conn)
	exchange := func(op byte, body []byte) byte {
		require.NoError(t, protocol.WriteFrame(conn, op, body))
		respOp, _, err := protocol.ReadFrame(r)
		require.NoError(t, err)
		return respOp
	}
	for range 5 {
		exchange(protocol.OpList, nil)
	}
	var missing protocol.Buffer
	missing.WriteBytes([]byte("nope"))
	require.Equal(t, protocol.OpError, exchange(protocol.OpDescribe, missing.Bytes()))
	var poll protocol.Buffer
	protocol.EncodeTaskDequeue(&poll, "missing-tasks", 50*time.Millisecond)
	exchange(protocol.OpDequeue, poll.Bytes())

	var view metrics.ServerView
	require.Eventually(t, func() bool {
		snap, err := n.Metrics(t.Context())
		require.NoError(t, err)
		view = snap.Server
		return opOf(view, "list_queues").Calls == 5 && opOf(view, "dequeue").Calls == 1
	}, 2*time.Second, time.Millisecond)

	assert.EqualValues(t, 1, view.Connections)
	list := opOf(view, "list_queues")
	assert.EqualValues(t, 5, list.Duration.Total)
	assert.Empty(t, list.Errors)
	describe := opOf(view, "describe_queue")
	assert.EqualValues(t, 1, describe.Calls)
	assert.EqualValues(t, map[string]int64{"queue_not_found": 1}, describe.Errors)
	dequeue := opOf(view, "dequeue")
	assert.Zero(t, dequeue.Duration.Total, "a long-poll is counted but never timed")
	for _, q := range func() []metrics.QueueView { s, _ := n.Metrics(t.Context()); return s.Queues }() {
		assert.NotEqual(t, metrics.ServerScope, q.Name, "the server is not a queue")
	}
}

// opOf finds one op's view, or a zero view when the server never registered it.
func opOf(v metrics.ServerView, name string) metrics.OpView {
	for _, o := range v.Ops {
		if o.Op == name {
			return o
		}
	}
	return metrics.OpView{}
}

// TestEveryOpcodeIsLabeled: each request opcode the protocol declares has a metric
// label, so no operation the server dispatches goes uncounted.
func TestEveryOpcodeIsLabeled(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filepath.Join("..", "transport", "protocol", "opcodes.go"), nil, 0)
	require.NoError(t, err)
	notRequests := map[string]bool{"OpError": true, "OpAuth": true}
	var seen int
	ast.Inspect(file, func(node ast.Node) bool {
		spec, ok := node.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for i, name := range spec.Names {
			if !strings.HasPrefix(name.Name, "Op") || notRequests[name.Name] || i >= len(spec.Values) {
				continue
			}
			lit, ok := spec.Values[i].(*ast.BasicLit)
			require.True(t, ok, "%s is not a literal", name.Name)
			code, err := strconv.ParseUint(lit.Value, 0, 8)
			require.NoError(t, err)
			_, labeled := opLabels[byte(code)]
			assert.True(t, labeled, "%s has no metric label in opLabels", name.Name)
			seen++
		}
		return true
	})
	assert.Equal(t, len(opLabels), seen, "opLabels names an opcode the protocol does not declare")
}
