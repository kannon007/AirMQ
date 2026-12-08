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

// ClientConn defines the common connection interface across TCP (gnet), TLS (crypto/tls), and WebSocket.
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

const maxCoalesceRetainCap = 64 * 1024

// gnetClientConn wraps a gnet.Conn with a double-buffered, self-flushing coalescing writer.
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
}

// NewGnetClientConn creates a thread-safe coalescing ClientConn from a gnet.Conn.
func NewGnetClientConn(c gnet.Conn) ClientConn {
	return &gnetClientConn{c: c}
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
	return g.c.Close()
}

func (g *gnetClientConn) RemoteAddr() net.Addr {
	return g.c.RemoteAddr()
}

func (g *gnetClientConn) RawConn() gnet.Conn {
	return g.c
}

// ConnContext stores per-connection metadata on active client connections.
type ConnContext struct {
	ClientID             string
	Username             string
	authed               atomic.Bool
	KeepAlive            time.Duration
	lastActiveNano       atomic.Int64
	Session              *session.Session
	ProtocolLevel        byte // V311 (4) or V50 (5)
	WillTopic            string
	WillMessage          []byte
	WillQoS              byte
	WillRetain           bool
	WillProperties       *protocol.Properties
	CleanDisconnect      bool
	AssignedClientID     bool
	SessionExpirySeconds uint32
	IsTLS                bool
	ClientCertCN         string   // Extracted from client certificate in mTLS
	ClientCertSANs       []string // Extracted DNS/URI SANs from client certificate in mTLS
	Transport            string   // "tcp", "tls", "ws", or "quic"
	ConnectedAt          time.Time
	MaxPacketSize        uint32 // MQTT 5.0 Maximum Packet Size (0 = unlimited)
	SessionGen           uint64 // Connection generation token matching Session.Generation

	protocolLevel atomic.Uint32
	keepAliveNano atomic.Int64
	maxPacketSize atomic.Uint32
	cleanDisc     atomic.Bool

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
	InboundQoS2Count     atomic.Int32
	inboundQoS2          map[uint16]struct{}
}

// NewConnContext initializes a ConnContext with safe defaults and current activity timestamp.
func NewConnContext() *ConnContext {
	now := time.Now()
	ctx := &ConnContext{
		ConnectedAt:   now,
		ProtocolLevel: protocol.V311,
		Transport:     "tcp",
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
	c.mu.Lock()
	c.ProtocolLevel = level
	c.mu.Unlock()
}

// GetKeepAlive returns the negotiated keepalive duration thread-safely.
func (c *ConnContext) GetKeepAlive() time.Duration {
	return time.Duration(c.keepAliveNano.Load())
}

// SetKeepAlive updates the negotiated keepalive duration thread-safely.
func (c *ConnContext) SetKeepAlive(d time.Duration) {
	c.keepAliveNano.Store(int64(d))
	c.mu.Lock()
	c.KeepAlive = d
	c.mu.Unlock()
}

// GetMaxPacketSize returns the client's Maximum Packet Size thread-safely.
func (c *ConnContext) GetMaxPacketSize() uint32 {
	return c.maxPacketSize.Load()
}

// SetMaxPacketSize updates the client's Maximum Packet Size thread-safely.
func (c *ConnContext) SetMaxPacketSize(sz uint32) {
	c.maxPacketSize.Store(sz)
	c.mu.Lock()
	c.MaxPacketSize = sz
	c.mu.Unlock()
}

// IsCleanDisconnect reports whether the client sent a normal DISCONNECT.
func (c *ConnContext) IsCleanDisconnect() bool {
	return c.cleanDisc.Load()
}

// SetCleanDisconnect marks whether the client disconnected cleanly.
func (c *ConnContext) SetCleanDisconnect(v bool) {
	c.cleanDisc.Store(v)
	c.mu.Lock()
	c.CleanDisconnect = v
	c.mu.Unlock()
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

// TrackInboundQoS2 records an inbound QoS 2 packet ID if within limit.
// Returns false if adding a new packet ID would exceed limit.
func (c *ConnContext) TrackInboundQoS2(pid uint16, limit int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inboundQoS2 == nil {
		c.inboundQoS2 = make(map[uint16]struct{})
	}
	if _, exists := c.inboundQoS2[pid]; exists {
		return true
	}
	if limit > 0 && len(c.inboundQoS2) >= limit {
		return false
	}
	c.inboundQoS2[pid] = struct{}{}
	c.InboundQoS2Count.Store(int32(len(c.inboundQoS2)))
	return true
}

// UntrackInboundQoS2 removes a completed inbound QoS 2 packet ID.
func (c *ConnContext) UntrackInboundQoS2(pid uint16) {
	c.mu.Lock()
	if c.inboundQoS2 != nil {
		delete(c.inboundQoS2, pid)
		c.InboundQoS2Count.Store(int32(len(c.inboundQoS2)))
	}
	c.mu.Unlock()
}
