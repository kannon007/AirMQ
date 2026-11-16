package server

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/panjf2000/gnet/v2"

	"mqtt/pkg/protocol"
	"mqtt/pkg/session"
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

// gnetClientConn wraps a gnet.Conn to satisfy the ClientConn interface thread-safely.
type gnetClientConn struct {
	c gnet.Conn
}

// NewGnetClientConn creates a thread-safe ClientConn from a gnet.Conn.
func NewGnetClientConn(c gnet.Conn) ClientConn {
	return &gnetClientConn{c: c}
}

func (g *gnetClientConn) Write(b []byte) (int, error) {
	err := g.c.AsyncWrite(b, nil)
	if err != nil {
		return 0, err
	}
	return len(b), nil
}

func (g *gnetClientConn) WriteAndClose(b []byte) error {
	return g.c.AsyncWrite(b, func(c gnet.Conn, err error) error {
		return c.Close()
	})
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
	ClientCertCN         string // Extracted from client certificate in mTLS
	Transport            string // "tcp", "tls", "ws", or "quic"
	ConnectedAt          time.Time
	MaxPacketSize        uint32 // MQTT 5.0 Maximum Packet Size (0 = unlimited)

	evicted            atomic.Bool
	connCounted        atomic.Bool
	closedOnce         atomic.Bool
	closing            atomic.Bool
	hasOfflineOverflow atomic.Bool
	entry              *clientEntry

	mu                   sync.Mutex
	TopicAliases         map[uint16]string
	AuthMethod           string
	ClientReceiveMax     uint16
	InitialSessionExpiry uint32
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
		TopicAliases:  make(map[uint16]string),
	}
	ctx.lastActiveNano.Store(now.UnixNano())
	return ctx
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
