package server

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/dmunish/mikyu/internal/metrics"
	"github.com/dmunish/mikyu/internal/node"
	"github.com/dmunish/mikyu/internal/queue/logqueue"
	"github.com/dmunish/mikyu/internal/queue/taskqueue"
	"github.com/dmunish/mikyu/internal/spec"
	"github.com/dmunish/mikyu/internal/transport/ipc"
	"github.com/dmunish/mikyu/internal/transport/protocol"
)

// Shutdown contract: Stop stops accepting and drains in-flight handlers, then
// the node is released. Parked waiters wake deterministically: an in-flight
// WAL.push completes or fails with ErrQueueClosed, a parked Fetch or Dequeue
// wakes with ErrQueueClosed, and a parked Tail or Stream yields ErrQueueClosed
// once and stops.

// Server accepts client connections and dispatches wire protocol frames to a local node.Node.
type Server struct {
	node      *node.Node
	listener  net.Listener
	tlsConfig *tls.Config
	maxConns  int
	slots     chan struct{}
	mu        sync.Mutex
	stopCh    chan struct{}
	doneCh    chan struct{}
	metrics   *serverMetrics
	auth      *authMode

	connsMu sync.Mutex
	conns   map[net.Conn]struct{}
}

type ServerOption func(*Server)

// New creates a new Server instance backed by the provided Node.
func New(n *node.Node, opts ...ServerOption) *Server {
	s := &Server{
		node:    n,
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
		conns:   make(map[net.Conn]struct{}),
		metrics: newServerMetrics(n.Collector().Registry().Scope(metrics.ServerScope)),
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.maxConns > 0 {
		s.slots = make(chan struct{}, s.maxConns)
	}
	if s.auth == nil {
		def, _ := NewAuthMode(spec.BuiltinSession())
		s.auth = def
	}
	return s
}

// WithAuth sets the connection verifier; the default is an anonymous (none) mode.
func WithAuth(m *authMode) ServerOption {
	return func(s *Server) {
		s.auth = m
	}
}

func WithTLS(tlsConfig *tls.Config) ServerOption {
	return func(s *Server) {
		s.tlsConfig = tlsConfig
	}
}

// WithMaxConnections caps concurrent client connections; zero or less means unlimited.
func WithMaxConnections(n int) ServerOption {
	return func(s *Server) {
		s.maxConns = n
	}
}

// getOrCreateLogQueue returns the stable server-side handle for name. The
// cache and retention registration live in the node.
func (s *Server) getOrCreateLogQueue(name string) (logqueue.Log, error) {
	return s.node.LogQueue(name)
}

// getOrCreateTaskQueue returns the stable server-side task handle for name.
func (s *Server) getOrCreateTaskQueue(name string) (taskqueue.Queue, error) {
	return s.node.TaskQueue(name)
}

// ListenAndServe binds to target (e.g. "tcp://:7420", "unix:///tmp/mikyu.sock") and serves incoming requests.
func (s *Server) ListenAndServe(target string) error {
	network, addr, err := protocol.ParseTarget(target)
	if err != nil {
		return err
	}

	var ln net.Listener
	if network == "unix" || network == "pipe" {
		ln, err = ipc.Listen(target)
	} else {
		ln, err = net.Listen(network, addr)
	}
	if err != nil {
		return fmt.Errorf("failed to listen on %s (%s): %w", network, addr, err)
	}

	if network == "tcp" && s.tlsConfig != nil {
		ln = tls.NewListener(ln, s.tlsConfig)
	}

	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()

	defer ln.Close()
	return s.Serve(ln)
}

// Serve accepts client connections on ln until closed.
func (s *Server) Serve(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.stopCh:
				return nil // Graceful server stop
			default:
				return err
			}
		}
		if !s.acquireSlot() {
			s.metrics.rejected.Inc()
			go s.rejectConn(conn)
			continue
		}
		go func() {
			defer s.releaseSlot()
			s.serveConn(conn)
		}()
	}
}

// acquireSlot reserves a connection slot, reporting false when the server is full.
func (s *Server) acquireSlot() bool {
	if s.slots == nil {
		return true
	}
	select {
	case s.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *Server) releaseSlot() {
	if s.slots == nil {
		return
	}
	<-s.slots
}

// rejectGrace bounds how long a rejected connection waits for the client's first frame.
const rejectGrace = time.Second

// rejectConn answers the client's first request with a connection-limit error and closes, so callers get a clear reason instead of a bare reset.
func (s *Server) rejectConn(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(rejectGrace))
	if _, _, err := protocol.ReadFrame(bufio.NewReader(conn)); err != nil {
		return
	}
	msg := fmt.Sprintf("%s: limit %d reached", protocol.ErrTooManyConnections, s.maxConns)
	_ = protocol.WriteFrame(conn, protocol.OpError, protocol.EncodeError(protocol.ErrCodeTooManyConnections, msg))
}

// Done returns a channel that is closed when the server shuts down.
func (s *Server) Done() <-chan struct{} {
	return s.doneCh
}

// Stop closes the listener and every active connection so parked handlers drain deterministically.
func (s *Server) Stop() {
	s.mu.Lock()
	select {
	case <-s.stopCh:
		s.mu.Unlock()
		return
	default:
		close(s.stopCh)
		if s.listener != nil {
			_ = s.listener.Close()
		}
		close(s.doneCh)
	}
	s.mu.Unlock()

	s.connsMu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.connsMu.Unlock()
}

func (s *Server) serveConn(conn net.Conn) {
	s.connsMu.Lock()
	s.conns[conn] = struct{}{}
	s.connsMu.Unlock()
	defer func() {
		s.connsMu.Lock()
		delete(s.conns, conn)
		s.connsMu.Unlock()
	}()

	s.metrics.connections.Add(1)
	defer s.metrics.connections.Add(-1)

	ctx, cancel := context.WithCancel(context.Background())

	r := bufio.NewReader(conn)

	// Auth handshake: read one frame. If it is OpAuth, verify and reply.
	op, body, err := protocol.ReadFrame(r)
	if err != nil {
		cancel()
		_ = conn.Close()
		return
	}
	authenticated := false
	if op == protocol.OpAuth {
		method, cred, derr := protocol.DecodeAuth(protocol.NewReader(body))
		if derr != nil || s.auth.Verify(method, cred, tlsStateOf(conn)) != nil {
			s.metrics.authFailures.Inc()
			_ = protocol.WriteFrame(conn, protocol.OpError,
				protocol.EncodeError(protocol.ErrCodeUnauthorized, "authentication failed"))
			cancel()
			_ = conn.Close()
			return
		}
		if err := protocol.WriteFrame(conn, protocol.OpAuth, nil); err != nil {
			cancel()
			_ = conn.Close()
			return
		}
		authenticated = true
		op, body, err = protocol.ReadFrame(r)
		if err != nil {
			cancel()
			_ = conn.Close()
			return
		}
	}
	if s.auth.Required() && !authenticated {
		s.metrics.authFailures.Inc()
		_ = protocol.WriteFrame(conn, protocol.OpError,
			protocol.EncodeError(protocol.ErrCodeUnauthorized, "authentication required"))
		cancel()
		_ = conn.Close()
		return
	}

	reqCh := make(chan request) // unbuffered: one frame of lookahead, natural backpressure

	var readerWG sync.WaitGroup
	readerWG.Go(func() {
		defer close(reqCh)
		defer cancel() // a dead reader must wake a handler parked on a long-poll
		select {
		case reqCh <- request{op: op, body: body}:
		case <-ctx.Done():
			return
		}
		var buf []byte
		for {
			op, body, next, err := protocol.ReadFrameInto(r, buf)
			buf = next
			if err != nil {
				return
			}
			select {
			case reqCh <- request{op: op, body: body}:
			case <-ctx.Done():
				return
			}
		}
	})

	for req := range reqCh {
		respOp, respBody, shouldShutdown, streamed := s.dispatch(ctx, conn, req.op, req.body)
		if !streamed {
			if err := protocol.WriteFrame(conn, respOp, respBody); err != nil {
				break
			}
		}
		if shouldShutdown {
			go s.Stop()
			break
		}
	}

	cancel()
	_ = conn.Close()
	readerWG.Wait()
}

// tlsStateOf returns the negotiated TLS state of conn, or nil for a plain connection.
func tlsStateOf(conn net.Conn) *tls.ConnectionState {
	if tc, ok := conn.(*tls.Conn); ok {
		st := tc.ConnectionState()
		return &st
	}
	return nil
}

type request struct {
	op   byte
	body []byte
}
