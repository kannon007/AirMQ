package server

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/panjf2000/gnet/v2"

	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/session"
)

// ClientConn defines the common connection interface across TCP (gnet), TLS (crypto/tls), WebSocket, and QUIC.
type ClientConn interface {
	Write(b []byte) (int, error)
	WriteAndClose(b []byte) error
	Close() error
	RemoteAddr() net.Addr
}

// clientEntry bundles an active ClientConn with its per-connection context.
type clientEntry struct {
	conn ClientConn
	ctx  *ConnContext
}

const (
	maxCoalesceRetainCap    = 64 * 1024
	defaultMaxPendingWrites = 8 * 1024 * 1024
)

// gnetClientConn wraps a gnet.Conn with a bounded double-buffered, self-flushing coalescing writer.
// At most one AsyncWrite is ever in flight per connection, preserving strict FIFO packet order,
// conforming to io.Writer (never retaining caller slices), and collapsing burst writes into
// single syscalls with zero timer latency.
type gnetClientConn struct {
	c            gnet.Conn
	mu           sync.Mutex
	bufs         [2][]byte
	writeIdx     int
	flushing     bool
	closePending bool
	maxPending   int
	onOverflow   func()
}

// NewGnetClientConn creates a thread-safe coalescing ClientConn from a gnet.Conn.
func NewGnetClientConn(c gnet.Conn) ClientConn {
	return newGnetClientConn(c, defaultMaxPendingWrites, nil)
}

func newGnetClientConn(c gnet.Conn, maxPending int, onOverflow func()) ClientConn {
	if maxPending <= 0 {
		maxPending = defaultMaxPendingWrites
	}
	return &gnetClientConn{
		c:          c,
		maxPending: maxPending,
		onOverflow: onOverflow,
	}
}

func (g *gnetClientConn) Write(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	g.mu.Lock()
	if g.closePending {
		g.mu.Unlock()
		return 0, net.ErrClosed
	}
	if g.maxPending > 0 && len(g.bufs[0])+len(g.bufs[1])+g.c.OutboundBuffered()+len(b) > g.maxPending {
		g.closePending = true
		g.bufs[0] = nil
		g.bufs[1] = nil
		g.mu.Unlock()
		if g.onOverflow != nil {
			g.onOverflow()
		}
		_ = g.c.Close()
		return 0, net.ErrClosed
	}
	g.bufs[g.writeIdx] = append(g.bufs[g.writeIdx], b...)
	if g.flushing {
		g.mu.Unlock()
		return len(b), nil
	}
	g.flushing = true
	idx := g.writeIdx
	g.writeIdx ^= 1
	batch := g.bufs[idx]
	g.mu.Unlock()

	if err := g.c.AsyncWrite(batch, g.onFlushDone); err != nil {
		g.mu.Lock()
		g.flushing = false
		g.bufs[0] = nil
		g.bufs[1] = nil
		g.mu.Unlock()
		return 0, err
	}
	return len(b), nil
}

func (g *gnetClientConn) WriteAndClose(b []byte) error {
	g.mu.Lock()
	if g.closePending {
		g.mu.Unlock()
		return nil
	}
	g.closePending = true
	if len(b) > 0 {
		g.bufs[g.writeIdx] = append(g.bufs[g.writeIdx], b...)
	}
	if g.flushing {
		g.mu.Unlock()
		return nil
	}
	if len(g.bufs[g.writeIdx]) == 0 {
		g.mu.Unlock()
		return g.c.Close()
	}
	g.flushing = true
	idx := g.writeIdx
	g.writeIdx ^= 1
	batch := g.bufs[idx]
	g.mu.Unlock()

	if err := g.c.AsyncWrite(batch, g.onFlushDone); err != nil {
		g.mu.Lock()
		g.flushing = false
		g.bufs[0] = nil
		g.bufs[1] = nil
		g.mu.Unlock()
		_ = g.c.Close()
		return err
	}
	return nil
}

func (g *gnetClientConn) onFlushDone(c gnet.Conn, err error) error {
	for round := 0; ; round++ {
		g.mu.Lock()
		sentIdx := g.writeIdx ^ 1
		if cap(g.bufs[sentIdx]) <= maxCoalesceRetainCap {
			g.bufs[sentIdx] = g.bufs[sentIdx][:0]
		} else {
			g.bufs[sentIdx] = nil
		}

		if err != nil {
			g.bufs[g.writeIdx] = nil
			g.flushing = false
			shouldClose := g.closePending
			g.mu.Unlock()
			if shouldClose {
				_ = c.Close()
			}
			return nil
		}

		if len(g.bufs[g.writeIdx]) == 0 {
			g.flushing = false
			shouldClose := g.closePending
			g.mu.Unlock()
			if shouldClose {
				return c.Close()
			}
			return nil
		}

		idx := g.writeIdx
		g.writeIdx ^= 1
		batch := g.bufs[idx]
		g.mu.Unlock()

		if round < 3 {
			// Already executing on the connection's eventloop goroutine: write directly.
			_, err = c.Write(batch)
			continue
		}
		if aerr := c.AsyncWrite(batch, g.onFlushDone); aerr != nil {
			g.mu.Lock()
			g.flushing = false
			g.bufs[0] = nil
			g.bufs[1] = nil
			g.mu.Unlock()
		}
		return nil
	}
}

func (g *gnetClientConn) Close() error {
	g.mu.Lock()
	g.closePending = true
	g.bufs[0] = nil
	g.bufs[1] = nil
	g.mu.Unlock()
	return g.c.Close()
}

func (g *gnetClientConn) RemoteAddr() net.Addr {
	return g.c.RemoteAddr()
}

func (g *gnetClientConn) RawConn() gnet.Conn {
	return g.c
}

// asyncWriter is a shared bounded double-buffered non-blocking outbound writer
// for blocking transports (TLS, WebSocket, QUIC). Publishing from gnet eventloops
// or background loops never blocks on slow subscribers; overflow or write timeout
// closes the underlying connection immediately.
type asyncWriter struct {
	mu           sync.Mutex
	bufs         [2][]byte
	writeIdx     int
	closed       bool
	closePending bool
	maxPending   int
	wakeCh       chan struct{}
	writeFn      func(b []byte, isFinal bool) error
	closeFn      func() error
	closeOnce    sync.Once
	onOverflow   func()
}

func (w *asyncWriter) closeUnderlying() error {
	var err error
	w.closeOnce.Do(func() {
		if w.closeFn != nil {
			err = w.closeFn()
		}
	})
	return err
}

func newAsyncWriter(maxPending int, writeFn func(b []byte, isFinal bool) error, closeFn func() error, onOverflow func()) *asyncWriter {
	if maxPending <= 0 {
		maxPending = defaultMaxPendingWrites
	}
	w := &asyncWriter{
		maxPending: maxPending,
		wakeCh:     make(chan struct{}, 1),
		writeFn:    writeFn,
		closeFn:    closeFn,
		onOverflow: onOverflow,
	}
	go w.loop()
	return w
}

func (w *asyncWriter) signal() {
	select {
	case w.wakeCh <- struct{}{}:
	default:
	}
}

func (w *asyncWriter) Write(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	w.mu.Lock()
	if w.closed || w.closePending {
		w.mu.Unlock()
		return 0, net.ErrClosed
	}
	if w.maxPending > 0 && len(w.bufs[0])+len(w.bufs[1])+len(b) > w.maxPending {
		w.closed = true
		w.closePending = true
		w.bufs[0] = nil
		w.bufs[1] = nil
		w.mu.Unlock()
		if w.onOverflow != nil {
			w.onOverflow()
		}
		_ = w.closeUnderlying()
		w.signal()
		return 0, net.ErrClosed
	}
	w.bufs[w.writeIdx] = append(w.bufs[w.writeIdx], b...)
	w.mu.Unlock()
	w.signal()
	return len(b), nil
}

func (w *asyncWriter) WriteAndClose(b []byte) error {
	w.mu.Lock()
	if w.closed || w.closePending {
		w.mu.Unlock()
		return nil
	}
	w.closePending = true
	if len(b) > 0 {
		w.bufs[w.writeIdx] = append(w.bufs[w.writeIdx], b...)
	}
	w.mu.Unlock()
	w.signal()
	return nil
}

func (w *asyncWriter) Close() error {
	w.mu.Lock()
	already := w.closed
	w.closed = true
	w.closePending = true
	w.bufs[0] = nil
	w.bufs[1] = nil
	w.mu.Unlock()
	w.signal()
	if !already {
		return w.closeUnderlying()
	}
	return nil
}

func (w *asyncWriter) loop() {
	for range w.wakeCh {
		for {
			w.mu.Lock()
			if w.closed {
				w.mu.Unlock()
				return
			}
			if len(w.bufs[w.writeIdx]) == 0 {
				if w.closePending {
					w.closed = true
					w.mu.Unlock()
					_ = w.closeUnderlying()
					return
				}
				w.mu.Unlock()
				break
			}
			idx := w.writeIdx
			w.writeIdx ^= 1
			batch := w.bufs[idx]
			isFinal := w.closePending
			w.mu.Unlock()

			err := w.writeFn(batch, isFinal)

			w.mu.Lock()
			if cap(w.bufs[idx]) <= maxCoalesceRetainCap {
				w.bufs[idx] = w.bufs[idx][:0]
			} else {
				w.bufs[idx] = nil
			}
			if err != nil {
				w.closed = true
				w.closePending = true
				w.bufs[0] = nil
				w.bufs[1] = nil
				w.mu.Unlock()
				_ = w.closeUnderlying()
				return
			}
			w.mu.Unlock()
		}
	}
}

// ConnContext stores per-connection metadata on active client connections.
type ConnContext struct {
	ClientID         string
	Username         string
	authed           atomic.Bool
	lastActiveNano   atomic.Int64
	Session          *session.Session
	WillTopic        string
	WillMessage      []byte
	WillQoS          byte
	WillRetain       bool
	WillProperties   *protocol.Properties
	AssignedClientID bool
	IsTLS            bool
	ClientCertCN     string   // Extracted from client certificate in mTLS
	ClientCertSANs   []string // Extracted DNS/URI SANs from client certificate in mTLS
	Transport        string   // "tcp", "tls", "ws", or "quic"
	ConnectedAt      time.Time
	SessionGen       uint64 // Connection generation token matching Session.Generation

	protocolLevel        atomic.Uint32
	keepAliveNano        atomic.Int64
	maxPacketSize        atomic.Uint32
	cleanDisc            atomic.Bool
	sessionExpirySeconds atomic.Uint32

	evicted            atomic.Bool
	connCounted        atomic.Bool
	closedOnce         atomic.Bool
	closing            atomic.Bool
	hasOfflineOverflow atomic.Bool
	entry              *clientEntry
	conn               ClientConn

	mu                   sync.Mutex
	TopicAliases         map[uint16]string
	AuthMethod           string
	ClientReceiveMax     uint16
	InitialSessionExpiry uint32
	pendingConnect       *protocol.ConnectPacket
}

// NewConnContext initializes a ConnContext with safe defaults and current activity timestamp.
func NewConnContext() *ConnContext {
	now := time.Now()
	ctx := &ConnContext{
		ConnectedAt: now,
		Transport:   "tcp",
	}
	ctx.protocolLevel.Store(uint32(protocol.V311))
	ctx.lastActiveNano.Store(now.UnixNano())
	return ctx
}

// GetProtocolLevel returns the MQTT protocol version thread-safely.
func (c *ConnContext) GetProtocolLevel() byte {
	return byte(c.protocolLevel.Load())
}

// SetProtocolLevel updates the MQTT protocol version thread-safely.
func (c *ConnContext) SetProtocolLevel(level byte) {
	c.protocolLevel.Store(uint32(level))
}

// GetKeepAlive returns the negotiated keepalive duration thread-safely.
func (c *ConnContext) GetKeepAlive() time.Duration {
	return time.Duration(c.keepAliveNano.Load())
}

// SetKeepAlive updates the negotiated keepalive duration thread-safely.
func (c *ConnContext) SetKeepAlive(d time.Duration) {
	c.keepAliveNano.Store(int64(d))
}

// GetMaxPacketSize returns the client's Maximum Packet Size thread-safely.
func (c *ConnContext) GetMaxPacketSize() uint32 {
	return c.maxPacketSize.Load()
}

// SetMaxPacketSize updates the client's Maximum Packet Size thread-safely.
func (c *ConnContext) SetMaxPacketSize(sz uint32) {
	c.maxPacketSize.Store(sz)
}

// IsCleanDisconnect reports whether the client sent a normal DISCONNECT.
func (c *ConnContext) IsCleanDisconnect() bool {
	return c.cleanDisc.Load()
}

// SetCleanDisconnect marks whether the client disconnected cleanly.
func (c *ConnContext) SetCleanDisconnect(v bool) {
	c.cleanDisc.Store(v)
}

// GetSessionExpiry returns the MQTT 5.0 Session Expiry Interval in seconds thread-safely.
func (c *ConnContext) GetSessionExpiry() uint32 {
	return c.sessionExpirySeconds.Load()
}

// SetSessionExpiry updates the MQTT 5.0 Session Expiry Interval in seconds thread-safely.
func (c *ConnContext) SetSessionExpiry(sec uint32) {
	c.sessionExpirySeconds.Store(sec)
}

// GetWillTopic returns the configured LWT topic thread-safely.
func (c *ConnContext) GetWillTopic() string {
	c.mu.Lock()
	t := c.WillTopic
	c.mu.Unlock()
	return t
}

// SetCertIdentity records the peer certificate CN and SANs under the connection mutex.
func (c *ConnContext) SetCertIdentity(cn string, sans []string) {
	c.mu.Lock()
	c.ClientCertCN = cn
	if len(sans) > 0 {
		c.ClientCertSANs = append([]string(nil), sans...)
	} else {
		c.ClientCertSANs = nil
	}
	c.mu.Unlock()
}

// GetCertIdentity returns a copy of the peer certificate CN and SANs.
func (c *ConnContext) GetCertIdentity() (string, []string) {
	c.mu.Lock()
	cn := c.ClientCertCN
	var sans []string
	if len(c.ClientCertSANs) > 0 {
		sans = append([]string(nil), c.ClientCertSANs...)
	}
	c.mu.Unlock()
	return cn, sans
}

// SetPendingConnect stores the initial CONNECT packet during pre-CONNACK Enhanced AUTH.
func (c *ConnContext) SetPendingConnect(p *protocol.ConnectPacket) {
	c.mu.Lock()
	c.pendingConnect = p
	c.mu.Unlock()
}

// GetPendingConnect retrieves the stashed CONNECT packet during pre-CONNACK Enhanced AUTH.
func (c *ConnContext) GetPendingConnect() *protocol.ConnectPacket {
	c.mu.Lock()
	p := c.pendingConnect
	c.mu.Unlock()
	return p
}

// Touch updates the last-active timestamp lock-free.
func (c *ConnContext) Touch() {
	c.lastActiveNano.Store(time.Now().UnixNano())
}

// LastActive returns the last-active timestamp.
func (c *ConnContext) LastActive() time.Time {
	return time.Unix(0, c.lastActiveNano.Load())
}

// IsAuthed reports whether the connection has completed MQTT CONNECT authentication.
func (c *ConnContext) IsAuthed() bool {
	return c.authed.Load()
}

// SetAuthed updates the connection's authenticated state.
func (c *ConnContext) SetAuthed(v bool) {
	c.authed.Store(v)
}

// SetTopicAlias records a topic alias mapping under the connection mutex.
func (c *ConnContext) SetTopicAlias(alias uint16, topic string) {
	c.mu.Lock()
	if c.TopicAliases == nil {
		c.TopicAliases = make(map[uint16]string)
	}
	c.TopicAliases[alias] = topic
	c.mu.Unlock()
}

// ResolveTopicAlias looks up a previously registered topic alias under the connection mutex.
func (c *ConnContext) ResolveTopicAlias(alias uint16) (string, bool) {
	c.mu.Lock()
	topic, ok := c.TopicAliases[alias]
	c.mu.Unlock()
	return topic, ok
}

// GetAuthMethod returns the active MQTT 5.0 Authentication Method under the connection mutex.
func (c *ConnContext) GetAuthMethod() string {
	c.mu.Lock()
	m := c.AuthMethod
	c.mu.Unlock()
	return m
}

// SetAuthMethod stores the MQTT 5.0 Authentication Method under the connection mutex.
func (c *ConnContext) SetAuthMethod(m string) {
	c.mu.Lock()
	c.AuthMethod = m
	c.mu.Unlock()
}

// GetClientReceiveMax returns the client's advertised Receive Maximum (0 if unset).
func (c *ConnContext) GetClientReceiveMax() uint16 {
	c.mu.Lock()
	rm := c.ClientReceiveMax
	c.mu.Unlock()
	return rm
}

// SetClientReceiveMax stores the client's advertised Receive Maximum.
func (c *ConnContext) SetClientReceiveMax(rm uint16) {
	c.mu.Lock()
	c.ClientReceiveMax = rm
	c.mu.Unlock()
}
