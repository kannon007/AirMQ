package server

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"log"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kannon007/AirMQ/pkg/cluster"
	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/limiter"
	"github.com/kannon007/AirMQ/pkg/metrics"
	"github.com/kannon007/AirMQ/pkg/pipeline"
	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/session"
	"github.com/kannon007/AirMQ/pkg/store"
	"github.com/kannon007/AirMQ/pkg/trie"
)

const (
	preAuthMaxPacketSize         = 64 * 1024
	brokerTopicAliasMax          = 64
	brokerReceiveMax             = 1024
	defaultInflightRetryInterval = 5 * time.Second
)

// BuildVersion is the broker build version, overridable via -ldflags "-X github.com/kannon007/AirMQ/pkg/server.BuildVersion=...".
var BuildVersion = "1.0.0"

// Config configures the MQTT server engine.
type Config struct {
	Addr                  string // e.g. "tcp://0.0.0.0:1883" (empty = no-TCP mode)
	BuildVersion          string // Optional build version override (defaults to BuildVersion var)
	Multicore             bool
	ReusePort             bool
	TCPKeepAlive          time.Duration
	HandshakeTimeout      time.Duration // Max duration to wait for CONNECT packet (defaults to 10s)
	MaxPacketSize         uint32        // Max inbound MQTT packet size post-auth (defaults to 4MB)
	MaxPendingWriteBytes  int           // Per-connection outbound write buffer cap (default max(2*MaxPacketSize, 8MB))
	MaxConnections        int           // Max concurrent connections across all transports (0 = unlimited)
	MaxSubscriptions      int           // Max active subscriptions per session (0 = unlimited)
	MaxTopicLevels        int           // Max topic hierarchy levels separated by '/' (0 = unlimited)
	WriteTimeout          time.Duration // Write deadline for TLS/WS/QUIC connections (defaults to 5s)
	InflightRetryInterval time.Duration // Retransmission interval for unacked QoS 1/2 packets (defaults to 5s)
	ConnLimit             limiter.ConnLimiterConfig
	PublishLimit          limiter.PublishLimiterConfig
	MetricsAddr           string // Optional dedicated Prometheus metrics HTTP address (e.g. ":8080")
}

type willTimerEntry struct {
	timer      *time.Timer
	cancelOnce sync.Once
	canceled   atomic.Bool
	pkt        *protocol.PublishPacket
	clientID   string
	username   string
	remoteAddr string
	certCN     string
	certSANs   []string
}

func (w *willTimerEntry) Cancel() {
	w.cancelOnce.Do(func() {
		w.canceled.Store(true)
		if w.timer != nil {
			w.timer.Stop()
		}
	})
}

type staticAddr struct {
	network string
	address string
}

func (a staticAddr) Network() string { return a.network }
func (a staticAddr) String() string  { return a.address }

// Server is the transport-agnostic high-performance MQTT Broker engine.
type Server struct {
	cfg              Config
	router           *trie.Router
	regularRouter    *trie.Router
	sharedMu         sync.RWMutex
	sharedRouters    map[string]*trie.TopicTree
	hasSharedSubs    atomic.Bool
	sessionMgr       *session.SessionManager
	store            store.MessageStore
	hookMgr          *hook.Manager
	clusterMesh      *cluster.ClusterMesh
	clusterRouter    *cluster.ClusterRouter
	pipeline         *pipeline.Pipeline
	pipelineRouter   *pipeline.Router
	conns            *connTable // 64-way sharded clientID -> *clientEntry
	unauthedConns    sync.Map   // ClientConn -> *ConnContext (Slowloris pre-auth timeout defense)
	pendingWills     sync.Map   // clientID -> *willTimerEntry
	persistedSessIDs sync.Map   // clientID -> struct{}
	clientLocks      [64]sync.Mutex
	sessionGen       atomic.Uint64
	shuttingDown     atomic.Bool
	ready            atomic.Bool
	readyCh          chan struct{}
	readyOnce        sync.Once
	bgOnce           sync.Once
	stopHeartbeat    chan struct{}
	stopOnce         sync.Once
	tcpMu            sync.Mutex
	tcpStop          func(context.Context) error
	connAcquireMu    sync.Mutex
	tlsServer        *TLSServer
	wsServer         *WSServer
	quicListener     *QUICListener
	listeners        *ListenerManager
	metrics          *metrics.Registry
	connLimiter      *limiter.ConnLimiter
	pubLimiter       *limiter.PublishLimiter
	metricsServer    *http.Server
	startTime        time.Time
	tcpAddr          string
	clientSeq        atomic.Uint64
	internalSubs     sync.Map // string (subID) -> *InternalSubscription
	hasInternalSubs  atomic.Bool
	internalSubSeq   atomic.Uint64
	offlineMu        sync.Mutex
	offlineCounts    map[string]int64
	inflightCount    atomic.Int64
	activeSubsCount  atomic.Int64
	memStatsMu       sync.Mutex
	memStatsAt       time.Time
	memAllocMB       float64
	memSysMB         float64
}

// NewServer initializes the broker server.
func NewServer(cfg Config, sStore store.MessageStore, hookMgr *hook.Manager, cr *cluster.ClusterRouter) *Server {
	if sStore == nil {
		sStore = store_NewMemoryStore()
	}
	if hookMgr == nil {
		hookMgr = hook.NewManager()
	}
	if cfg.MaxPacketSize == 0 {
		cfg.MaxPacketSize = protocol.DefaultMaxPacketSize
	}

	reg := metrics.NewRegistry()
	var connLimiter *limiter.ConnLimiter
	if cfg.ConnLimit.GlobalRate > 0 || cfg.ConnLimit.IPRate > 0 {
		connLimiter = limiter.NewConnLimiter(cfg.ConnLimit)
	}
	var pubLimiter *limiter.PublishLimiter
	if cfg.PublishLimit.Rate > 0 {
		pubLimiter = limiter.NewPublishLimiter(cfg.PublishLimit)
	}

	tcpAddr := strings.TrimPrefix(cfg.Addr, "tcp://")
	tcpAddr = strings.TrimPrefix(tcpAddr, "tcp4://")
	tcpAddr = strings.TrimPrefix(tcpAddr, "tcp6://")

	s := &Server{
		cfg:            cfg,
		router:         trie.NewRouter(),
		regularRouter:  trie.NewRouter(),
		sharedRouters:  make(map[string]*trie.TopicTree),
		sessionMgr:     session.NewSessionManager(),
		store:          sStore,
		hookMgr:        hookMgr,
		clusterRouter:  cr,
		readyCh:        make(chan struct{}),
		stopHeartbeat:  make(chan struct{}),
		listeners:      NewListenerManager(),
		metrics:        reg,
		connLimiter:    connLimiter,
		pubLimiter:     pubLimiter,
		pipelineRouter: pipeline.NewRouter(),
		conns:          newConnTable(),
		startTime:      time.Now(),
		tcpAddr:        tcpAddr,
		offlineCounts:  make(map[string]int64),
	}

	s.recoverSessions()
	s.updateRetainedMetric()
	s.metrics.SetInflightCount(s.inflightCount.Load())

	if cfg.MetricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", reg.Handler())
		mux.Handle("/healthz", metrics.LivenessHandler())
		mux.Handle("/readyz", metrics.ReadinessHandler(s.isReady))
		srv := &http.Server{
			Addr:              cfg.MetricsAddr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       60 * time.Second,
			MaxHeaderBytes:    64 * 1024,
		}
		s.metricsServer = srv
		go func() {
			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("Metrics HTTP server error: %v", err)
			}
		}()
	}

	return s
}

// Ready returns a channel that is closed once at least one transport listener is ready.
func (s *Server) Ready() <-chan struct{} {
	return s.readyCh
}

func (s *Server) markReady() {
	s.ready.Store(true)
	s.readyOnce.Do(func() {
		close(s.readyCh)
	})
}

func (s *Server) ensureBackgroundLoops() {
	s.bgOnce.Do(func() {
		go s.startHeartbeatLoop()
	})
}

func (s *Server) setTCPStop(fn func(context.Context) error) {
	s.tcpMu.Lock()
	s.tcpStop = fn
	s.tcpMu.Unlock()
}

func (s *Server) stopTCP(ctx context.Context) error {
	s.tcpMu.Lock()
	fn := s.tcpStop
	s.tcpStop = nil
	s.tcpMu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

func (s *Server) buildVersion() string {
	if s.cfg.BuildVersion != "" {
		return s.cfg.BuildVersion
	}
	return BuildVersion
}

func (s *Server) maxPendingWriteBytes() int {
	if s.cfg.MaxPendingWriteBytes > 0 {
		return s.cfg.MaxPendingWriteBytes
	}
	v := 2 * int(s.cfg.MaxPacketSize)
	if v < defaultMaxPendingWrites {
		v = defaultMaxPendingWrites
	}
	return v
}

func (s *Server) isReady() bool {
	if s.shuttingDown.Load() {
		return false
	}
	return s.ready.Load() || s.tlsServer != nil || s.wsServer != nil || s.quicListener != nil
}

func (s *Server) getWriteTimeout() time.Duration {
	if s.cfg.WriteTimeout > 0 {
		return s.cfg.WriteTimeout
	}
	return defaultWriteTimeout
}

func (s *Server) activeConnectionsCount() int64 {
	return s.metrics.ConnsActiveTCP.Load() +
		s.metrics.ConnsActiveTLS.Load() +
		s.metrics.ConnsActiveWS.Load() +
		s.metrics.ConnsActiveQUIC.Load()
}

func (s *Server) allowNewConn() bool {
	if s.cfg.MaxConnections <= 0 {
		return true
	}
	return s.activeConnectionsCount() < int64(s.cfg.MaxConnections)
}

// tryAcquireConn atomically enforces connection rate limiting and MaxConnections,
// incrementing the active connection gauge before any TLS/WS/QUIC handshake begins.
func (s *Server) tryAcquireConn(transport, remoteAddr string) bool {
	if s.connLimiter != nil && !s.connLimiter.Allow(remoteAddr) {
		s.metrics.IncRateLimitDropped("conn")
		s.metrics.IncConnect("rejected")
		return false
	}
	s.connAcquireMu.Lock()
	if s.cfg.MaxConnections > 0 && s.activeConnectionsCount() >= int64(s.cfg.MaxConnections) {
		s.connAcquireMu.Unlock()
		s.metrics.IncRateLimitDropped("conn")
		s.metrics.IncConnect("rejected")
		return false
	}
	s.metrics.IncConnActive(transport)
	s.connAcquireMu.Unlock()
	return true
}

func (s *Server) exceedsMaxTopicLevels(topic string) bool {
	if s.cfg.MaxTopicLevels <= 0 {
		return false
	}
	_, actualTopic, _ := trie.ParseSharedTopic(topic)
	return strings.Count(actualTopic, "/")+1 > s.cfg.MaxTopicLevels
}

func (s *Server) clientLock(clientID string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(clientID))
	return &s.clientLocks[h.Sum32()%64]
}

func (s *Server) newHookClientContext(clientID, username, remoteAddr string, ctx *ConnContext) *hook.ClientContext {
	hookCtx := hook.NewClientContext(clientID, username, remoteAddr)
	if ctx != nil {
		cn, sans := ctx.GetCertIdentity()
		hookCtx.ClientCertCN = cn
		if len(sans) > 0 {
			hookCtx.ClientCertSANs = append([]string(nil), sans...)
		}
		if cn != "" {
			hookCtx.SetMeta("cert_cn", cn)
		}
		if len(sans) > 0 {
			hookCtx.SetMeta("cert_sans", append([]string(nil), sans...))
		}
	}
	return hookCtx
}

func (s *Server) subscribeLocalRouter(topic, clientID string, qos byte, opt trie.SubOption) {
	s.router.Subscribe(topic, clientID, qos, opt)
	if group, _, isShared := trie.ParseSharedTopic(topic); isShared {
		s.sharedMu.Lock()
		r, ok := s.sharedRouters[group]
		if !ok {
			r = trie.NewTopicTree()
			s.sharedRouters[group] = r
		}
		r.Subscribe(topic, clientID, qos, opt)
		s.hasSharedSubs.Store(true)
		s.sharedMu.Unlock()
	} else {
		s.regularRouter.Subscribe(topic, clientID, qos, opt)
	}
}

func (s *Server) unsubscribeLocalRouter(topic, clientID string) {
	s.router.Unsubscribe(topic, clientID)
	if group, _, isShared := trie.ParseSharedTopic(topic); isShared {
		s.sharedMu.Lock()
		if r := s.sharedRouters[group]; r != nil {
			r.Unsubscribe(topic, clientID)
			if !r.HasSubscriptions() {
				delete(s.sharedRouters, group)
			}
		}
		s.hasSharedSubs.Store(len(s.sharedRouters) > 0)
		s.sharedMu.Unlock()
	} else {
		s.regularRouter.Unsubscribe(topic, clientID)
	}
}

func (s *Server) updateRetainedMetric() {
	if s.store == nil || s.metrics == nil {
		return
	}
	if retained, err := s.store.GetAllRetained(); err == nil {
		s.metrics.SetRetainedCount(int64(len(retained)))
	}
}

func (s *Server) updateOfflineGaugeLocked() {
	var total int64
	for _, c := range s.offlineCounts {
		total += c
	}
	s.metrics.SetOfflineCount(total)
}

func (s *Server) recordOfflineAdd(clientID string, delta int64) {
	if s.metrics == nil || delta <= 0 {
		return
	}
	s.offlineMu.Lock()
	s.offlineCounts[clientID] += delta
	s.updateOfflineGaugeLocked()
	s.offlineMu.Unlock()
}

func (s *Server) recordOfflinePop(clientID string, popped int, hasMore bool) {
	if s.metrics == nil {
		return
	}
	s.offlineMu.Lock()
	if !hasMore {
		delete(s.offlineCounts, clientID)
	} else if cur := s.offlineCounts[clientID] - int64(popped); cur > 0 {
		s.offlineCounts[clientID] = cur
	} else {
		delete(s.offlineCounts, clientID)
	}
	s.updateOfflineGaugeLocked()
	s.offlineMu.Unlock()
}

func (s *Server) recordOfflineClear(clientID string) {
	if s.metrics == nil {
		return
	}
	s.offlineMu.Lock()
	delete(s.offlineCounts, clientID)
	s.updateOfflineGaugeLocked()
	s.offlineMu.Unlock()
}

func (s *Server) pushInflight(sess *session.Session, msg *session.InflightMessage) error {
	if sess == nil || sess.Inflight == nil {
		return session.ErrInflightFull
	}
	before := sess.Inflight.Len()
	if err := sess.Inflight.Push(msg); err != nil {
		return err
	}
	after := sess.Inflight.Len()
	if after > before {
		s.metrics.SetInflightCount(s.inflightCount.Add(int64(after - before)))
	}
	return nil
}

func (s *Server) ackInflight(sess *session.Session, pid uint16) (*session.InflightMessage, bool) {
	if sess == nil || sess.Inflight == nil {
		return nil, false
	}
	msg, ok := sess.Inflight.Ack(pid)
	if ok {
		s.metrics.SetInflightCount(s.inflightCount.Add(-1))
	}
	return msg, ok
}

func (s *Server) ackMatchingInflight(sess *session.Session, pid uint16, state session.InflightState) (*session.InflightMessage, bool) {
	if sess == nil || sess.Inflight == nil {
		return nil, false
	}
	msg, ok := sess.Inflight.AckMatching(pid, state)
	if ok {
		s.metrics.SetInflightCount(s.inflightCount.Add(-1))
	}
	return msg, ok
}

func allocatePacketID(sess *session.Session) (uint16, error) {
	if sess == nil || sess.PacketIDs == nil {
		return 0, session.ErrNoAvailablePacketID
	}
	return sess.PacketIDs.Allocate()
}

func (s *Server) asyncEvictConn(old *clientEntry) {
	if old == nil || old.conn == nil {
		return
	}
	if old.ctx != nil && old.ctx.GetProtocolLevel() == protocol.V50 {
		disc := &protocol.DisconnectPacket{ReasonCode: protocol.ReasonSessionTakenOver}
		if d, err := disc.Encode(); err == nil {
			go func(conn ClientConn, payload []byte) {
				_ = conn.WriteAndClose(payload)
			}(old.conn, d)
			return
		}
	}
	go func(conn ClientConn) {
		_ = conn.Close()
	}(old.conn)
}

func (s *Server) maxInboundSize(ctx *ConnContext) int {
	if ctx != nil && !ctx.IsAuthed() {
		return preAuthMaxPacketSize
	}
	if s.cfg.MaxPacketSize > 0 {
		return int(s.cfg.MaxPacketSize)
	}
	return protocol.DefaultMaxPacketSize
}

// handleDecodeError sends protocol-compliant rejection frames (e.g. CONNACK on unsupported
// protocol version [MQTT-3.1.2-2], DISCONNECT(ReasonPacketTooLarge) on authed V5) before closing.
func (s *Server) handleDecodeError(c ClientConn, ctx *ConnContext, err error, rawFrame []byte) TransportAction {
	if errors.Is(err, protocol.ErrUnsupportedProtocolVersion) {
		protoLevel := byte(protocol.V311)
		if len(rawFrame) >= 2 && (rawFrame[0]>>4) == protocol.CONNECT {
			if _, varLen, remErr := protocol.DecodeRemainingLength(rawFrame[1:]); remErr == nil {
				hdrEnd := 1 + varLen
				if len(rawFrame) >= hdrEnd+2 {
					nameLen := int(binary.BigEndian.Uint16(rawFrame[hdrEnd : hdrEnd+2]))
					lvlIdx := hdrEnd + 2 + nameLen
					if lvlIdx < len(rawFrame) {
						protoLevel = rawFrame[lvlIdx]
					}
				}
			}
		}
		var connack *protocol.ConnackPacket
		if protoLevel >= protocol.V50 {
			connack = &protocol.ConnackPacket{
				ProtocolLevel: protocol.V50,
				ReasonCode:    protocol.ReasonUnsupportedProtocolVersion,
			}
		} else {
			connack = &protocol.ConnackPacket{
				ProtocolLevel: protocol.V311,
				ReturnCode:    protocol.CodeUnacceptableProtocolVersion,
			}
		}
		data, _ := connack.Encode()
		return s.writeAndClose(c, ctx, data)
	}
	if errors.Is(err, protocol.ErrPacketTooLarge) && ctx != nil && ctx.IsAuthed() && ctx.GetProtocolLevel() == protocol.V50 {
		return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonPacketTooLarge)
	}
	return ActionClose
}

func (s *Server) isClientOnline(clientID string) bool {
	_, ok := s.conns.Load(clientID)
	return ok
}

func (s *Server) hasOnlineSharedMember(group string) bool {
	s.sharedMu.RLock()
	r := s.sharedRouters[group]
	s.sharedMu.RUnlock()
	if r == nil {
		return false
	}
	// Check whether any online client holds a subscription in this shared group
	found := false
	s.conns.Range(func(_ string, entry *clientEntry) bool {
		if entry == nil || entry.ctx == nil || entry.ctx.Session == nil {
			return true
		}
		for topic := range entry.ctx.Session.GetSubscriptions() {
			if grp, _, isShared := trie.ParseSharedTopic(topic); isShared && grp == group {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

func (s *Server) notifyClusterSharedPresence(subs map[string]byte) {
	if s.clusterMesh == nil || len(subs) == 0 {
		return
	}
	seen := make(map[string]struct{})
	for topic := range subs {
		if grp, _, isShared := trie.ParseSharedTopic(topic); isShared {
			if _, ok := seen[grp]; ok {
				continue
			}
			seen[grp] = struct{}{}
			s.clusterMesh.SetLocalSharedGroupOnline(grp, s.hasOnlineSharedMember(grp))
		}
	}
}

func (s *Server) recoverSessions() {
	if s.store == nil {
		return
	}
	persisted, err := s.store.LoadAllSessions()
	if err != nil {
		return
	}
	now := time.Now()
	for _, ps := range persisted {
		if ps == nil || ps.ClientID == "" {
			continue
		}
		expired := ps.CleanSession || ps.ExpiryInterval == 0
		if !expired && ps.ExpiryInterval != 0xFFFFFFFF && ps.DisconnectedAt > 0 {
			expAt := time.Unix(ps.DisconnectedAt, 0).Add(time.Duration(ps.ExpiryInterval) * time.Second)
			if now.After(expAt) || now.Equal(expAt) {
				expired = true
			}
		}
		if expired {
			_ = s.store.DeleteSession(ps.ClientID)
			_ = s.store.ClearOffline(ps.ClientID)
			continue
		}

		sess := session.NewSession(ps.ClientID, ps.CleanSession)
		sess.IsConnected = false
		sess.ExpiryInterval = ps.ExpiryInterval
		if ps.DisconnectedAt > 0 {
			sess.DisconnectedAt = time.Unix(ps.DisconnectedAt, 0)
		}
		for topic, psub := range ps.Subscriptions {
			opt := trie.SubOption{
				NoLocal:           psub.NoLocal,
				RetainAsPublished: psub.RetainAsPublished,
				RetainHandling:    psub.RetainHandling,
				SubscriptionID:    psub.SubscriptionID,
			}
			sess.AddSubscriptionOpt(topic, psub.QoS, opt)
			s.subscribeLocalRouter(topic, ps.ClientID, psub.QoS, opt)
		}
		if len(ps.Subscriptions) > 0 {
			s.activeSubsCount.Add(int64(len(ps.Subscriptions)))
		}
		if len(ps.Inflight) > 0 {
			nowUnix := now.Unix()
			restored := make([]*session.InflightMessage, 0, len(ps.Inflight))
			for _, pinf := range ps.Inflight {
				if pinf.PacketID == 0 {
					continue
				}
				pkt, valid := store.FilterAndDecrementExpiry(&pinf.Message, nowUnix)
				if !valid || pkt == nil {
					continue
				}
				pkt.PacketID = pinf.PacketID
				sess.PacketIDs.MarkInUse(pinf.PacketID)
				restored = append(restored, &session.InflightMessage{
					PacketID:   pinf.PacketID,
					Packet:     pkt,
					Timestamp:  now,
					LastSentAt: now.UnixNano(),
					PubrelSent: pinf.State == uint8(session.InflightPubrel),
					ExpiryTime: expiryTimeFromProps(pkt.Properties, now),
				})
			}
			sess.Inflight.Restore(restored)
			if cnt := sess.Inflight.Len(); cnt > 0 {
				s.inflightCount.Add(int64(cnt))
			}
		}
		if len(ps.QoS2Packets) > 0 {
			sess.RestoreQoS2Packets(ps.QoS2Packets)
		} else if len(ps.QoS2Inflight) > 0 {
			sess.RestoreQoS2Inflight(ps.QoS2Inflight)
		}
		s.sessionMgr.RestoreSession(sess)
		s.persistedSessIDs.Store(ps.ClientID, struct{}{})
	}
}

func (s *Server) buildPersistedSession(sess *session.Session) *store.PersistedSession {
	if sess == nil || sess.ClientID == "" {
		return nil
	}
	now := time.Now()
	subs := sess.GetSubscriptions()
	opts := sess.GetSubscriptionOpts()
	expiry, disconnectedAt := sess.GetExpiryAndDisconnect()
	ps := &store.PersistedSession{
		ClientID:       sess.ClientID,
		CleanSession:   sess.IsCleanSession(),
		ExpiryInterval: expiry,
		Subscriptions:  make(map[string]store.PersistedSub, len(subs)),
	}
	if !disconnectedAt.IsZero() {
		ps.DisconnectedAt = disconnectedAt.Unix()
	}
	for topic, qos := range subs {
		opt := opts[topic]
		ps.Subscriptions[topic] = store.PersistedSub{
			QoS:               qos,
			NoLocal:           opt.NoLocal,
			RetainAsPublished: opt.RetainAsPublished,
			RetainHandling:    opt.RetainHandling,
			SubscriptionID:    opt.SubscriptionID,
		}
	}
	if sess.Inflight != nil {
		snap := sess.Inflight.Snapshot()
		if len(snap) > 0 {
			ps.Inflight = make([]store.PersistedInflight, 0, len(snap))
			for _, inf := range snap {
				if inf == nil || inf.PacketID == 0 {
					continue
				}
				if !inf.ExpiryTime.IsZero() && now.After(inf.ExpiryTime) {
					continue
				}
				state := uint8(session.InflightPublish)
				if inf.PubrelSent {
					state = uint8(session.InflightPubrel)
				}
				var msg store.StoredMessage
				if inf.Packet != nil {
					cp := store.ClonePublishForStorage(inf.Packet)
					savedAt := inf.Timestamp.Unix()
					if savedAt <= 0 {
						savedAt = now.Unix()
					}
					msg = store.StoredMessage{
						Topic:      cp.Topic,
						Payload:    cp.Payload,
						QoS:        cp.QoS,
						Retain:     cp.Retain,
						PacketID:   inf.PacketID,
						Properties: cp.Properties,
						SavedAt:    savedAt,
					}
					if !inf.ExpiryTime.IsZero() {
						rem := uint32(inf.ExpiryTime.Sub(now).Seconds())
						if rem == 0 {
							rem = 1
						}
						if msg.Properties == nil {
							msg.Properties = &protocol.Properties{}
						}
						msg.Properties.MessageExpiryInterval = &rem
						msg.SavedAt = now.Unix()
					}
				}
				ps.Inflight = append(ps.Inflight, store.PersistedInflight{
					PacketID: inf.PacketID,
					State:    state,
					Message:  msg,
				})
			}
		}
	}
	ps.QoS2Inflight = sess.ExportQoS2Inflight()
	ps.QoS2Packets = sess.ExportQoS2Packets()
	return ps
}

func (s *Server) persistSession(sess *session.Session) {
	if s.store == nil || sess == nil || sess.ClientID == "" {
		return
	}
	ps := s.buildPersistedSession(sess)
	if ps == nil {
		return
	}
	s.persistedSessIDs.Store(sess.ClientID, struct{}{})
	_ = s.store.SaveSession(ps)
}

func (s *Server) cleanupExpiredSessionState(clientID string, subs map[string]byte) {
	s.persistedSessIDs.Delete(clientID)
	if len(subs) > 0 {
		s.activeSubsCount.Add(-int64(len(subs)))
	}
	for topic := range subs {
		s.unsubscribeLocalRouter(topic, clientID)
		if s.clusterMesh != nil {
			_ = s.clusterMesh.BroadcastRoute("", topic, 2)
		}
	}
	s.notifyClusterSharedPresence(subs)
	if s.store != nil {
		_ = s.store.ClearOffline(clientID)
		s.recordOfflineClear(clientID)
		_ = s.store.DeleteSession(clientID)
	}
}

func store_NewMemoryStore() store.MessageStore {
	return store.NewMemoryStore()
}

// Metrics returns the Prometheus metrics registry.
func (s *Server) Metrics() *metrics.Registry {
	return s.metrics
}

// Stop gracefully shuts down the server.
func (s *Server) Stop(ctx context.Context) error {
	s.shuttingDown.Store(true)
	s.ready.Store(false)
	s.stopOnce.Do(func() {
		close(s.stopHeartbeat)
	})

	// Cancel/flush pending delayed Will timers cleanly
	s.pendingWills.Range(func(key, value any) bool {
		if entry, ok := value.(*willTimerEntry); ok {
			entry.Cancel()
		}
		s.pendingWills.Delete(key)
		return true
	})

	// Send MQTT 5.0 DISCONNECT(ReasonServerShuttingDown) and persist durable sessions/inflight
	var discV5Bytes []byte
	if d, err := (&protocol.DisconnectPacket{ReasonCode: protocol.ReasonServerShuttingDown}).Encode(); err == nil {
		discV5Bytes = d
	}

	s.conns.Range(func(_ string, entry *clientEntry) bool {
		if entry == nil || entry.ctx == nil {
			return true
		}
		protoLevel := entry.ctx.GetProtocolLevel()
		if protoLevel == protocol.V50 && entry.conn != nil && len(discV5Bytes) > 0 {
			entry.ctx.SetCleanDisconnect(true)
			_, _ = entry.conn.Write(discV5Bytes)
		}
		sess := entry.ctx.Session
		if sess != nil {
			sessExpiry := entry.ctx.GetSessionExpiry()
			willPersist := (protoLevel <= protocol.V311 && !sess.IsCleanSession()) ||
				(protoLevel == protocol.V50 && sessExpiry > 0)
			if willPersist {
				expiry := sessExpiry
				if protoLevel <= protocol.V311 {
					expiry = 0xFFFFFFFF
				}
				mu := s.clientLock(sess.ClientID)
				mu.Lock()
				if curSess, ok := s.sessionMgr.Get(sess.ClientID); ok && curSess == sess && sess.GetGeneration() == entry.ctx.SessionGen {
					sess.SetDisconnected(time.Now(), expiry)
					s.persistSession(sess)
				}
				mu.Unlock()
			}
		}
		return true
	})
	s.persistedSessIDs.Range(func(key, _ any) bool {
		cid, ok := key.(string)
		if !ok {
			return true
		}
		mu := s.clientLock(cid)
		mu.Lock()
		if sess, exists := s.sessionMgr.Get(cid); exists && sess != nil && !sess.IsCleanSession() {
			s.persistSession(sess)
		}
		mu.Unlock()
		return true
	})

	if s.listeners != nil {
		_ = s.listeners.StopAll(ctx)
	}
	if s.tlsServer != nil {
		_ = s.tlsServer.Stop()
	}
	if s.wsServer != nil {
		_ = s.wsServer.Stop(ctx)
	}
	if s.quicListener != nil {
		_ = s.quicListener.Stop(ctx)
	}
	if s.metricsServer != nil {
		_ = s.metricsServer.Shutdown(ctx)
	}
	engErr := s.stopTCP(ctx)
	if s.pipeline != nil {
		_ = s.pipeline.Close()
	}
	if s.hookMgr != nil {
		_ = s.hookMgr.Close()
	}
	if s.store != nil {
		_ = s.store.Close()
	}
	return engErr
}

func (s *Server) startHeartbeatLoop() {
	retryInterval := s.cfg.InflightRetryInterval
	if retryInterval <= 0 {
		retryInterval = defaultInflightRetryInterval
	}
	tickInterval := time.Second
	if retryInterval < tickInterval {
		tickInterval = retryInterval
		if tickInterval < 50*time.Millisecond {
			tickInterval = 50 * time.Millisecond
		}
	}
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopHeartbeat:
			return
		case now := <-ticker.C:
			// 1. Check unauthenticated connections for handshake timeout (Slowloris defense)
			handshakeTimeout := s.cfg.HandshakeTimeout
			if handshakeTimeout <= 0 {
				handshakeTimeout = 10 * time.Second
			}
			s.unauthedConns.Range(func(key, value any) bool {
				conn, ok := key.(ClientConn)
				if !ok {
					return true
				}
				uctx, ok := value.(*ConnContext)
				if !ok || uctx == nil {
					return true
				}
				if !uctx.IsAuthed() && now.Sub(uctx.ConnectedAt) > handshakeTimeout {
					log.Printf("Unauthenticated connection %s handshake timed out (%v > %v), evicting",
						conn.RemoteAddr(), now.Sub(uctx.ConnectedAt), handshakeTimeout)
					_ = conn.Close()
					s.unauthedConns.Delete(key)
				}
				return true
			})

			// 2. KeepAlive eviction and periodic QoS 1/2 inflight maintenance
			s.conns.Range(func(_ string, entry *clientEntry) bool {
				if entry == nil || entry.ctx == nil {
					return true
				}
				keepAlive := entry.ctx.GetKeepAlive()
				if keepAlive > 0 {
					// MQTT spec: 1.5 * KeepAlive
					timeout := (keepAlive * 3) / 2
					lastAct := entry.ctx.LastActive()
					if now.Sub(lastAct) > timeout {
						log.Printf("Client %s keepalive timeout (%v > %v), evicting", entry.ctx.ClientID, now.Sub(lastAct), timeout)
						_ = entry.conn.Close()
						return true
					}
				}
				if sess := entry.ctx.Session; sess != nil && sess.Inflight != nil && entry.conn != nil {
					protoLevel := entry.ctx.GetProtocolLevel()
					if protoLevel == protocol.V50 {
						// MQTT 5.0 [MQTT-4.4.0-1]: MUST NOT retransmit on an active connection;
						// only expire inflight messages past ExpiryTime.
						snap := sess.Inflight.Snapshot()
						expiredAny := false
						if len(snap) > 0 {
							mu := s.clientLock(entry.ctx.ClientID)
							mu.Lock()
							for _, inf := range snap {
								if inf != nil && !inf.ExpiryTime.IsZero() && now.After(inf.ExpiryTime) {
									if _, acked := s.ackInflight(sess, inf.PacketID); acked {
										sess.PacketIDs.Release(inf.PacketID)
										expiredAny = true
									}
								}
							}
							mu.Unlock()
						}
						if expiredAny {
							s.flushPendingOffline(entry.ctx)
						}
						return true
					}

					// MQTT 3.1 / 3.1.1: periodic retransmission of unacked inflight packets
					due := sess.Inflight.DueForRetransmit(now, retryInterval)
					if len(due) > 0 {
						mu := s.clientLock(entry.ctx.ClientID)
						mu.Lock()
						expiredAny := false
						for _, inf := range due {
							if inf == nil {
								continue
							}
							if !inf.ExpiryTime.IsZero() && now.After(inf.ExpiryTime) {
								if _, acked := s.ackInflight(sess, inf.PacketID); acked {
									sess.PacketIDs.Release(inf.PacketID)
									expiredAny = true
								}
								continue
							}
							if inf.PubrelSent {
								pubrel := &protocol.PubrelPacket{
									PacketID:   inf.PacketID,
									ReasonCode: protocol.ReasonSuccess,
								}
								if enc, err := pubrel.Encode(); err == nil {
									_, _ = entry.conn.Write(enc)
								}
								continue
							}
							if inf.Packet != nil {
								pktCopy := *inf.Packet
								pktCopy.ProtocolLevel = protoLevel
								pktCopy.Dup = true
								pktCopy.Properties = inf.Packet.Properties.CloneForForward()
								if !inf.ExpiryTime.IsZero() {
									rem := uint32(inf.ExpiryTime.Sub(now).Seconds())
									if rem == 0 {
										rem = 1
									}
									if pktCopy.Properties == nil {
										pktCopy.Properties = &protocol.Properties{}
									}
									pktCopy.Properties.MessageExpiryInterval = &rem
								}
								if enc, err := pktCopy.Encode(); err == nil {
									maxSz := entry.ctx.GetMaxPacketSize()
									if maxSz > 0 && uint32(len(enc)) > maxSz {
										if _, acked := s.ackInflight(sess, inf.PacketID); acked {
											sess.PacketIDs.Release(inf.PacketID)
											expiredAny = true
										}
										continue
									}
									_, _ = entry.conn.Write(enc)
								}
							}
						}
						mu.Unlock()
						if expiredAny {
							s.flushPendingOffline(entry.ctx)
						}
					}
				}
				return true
			})

			// 3. Garbage collect expired MQTT sessions safely under per-ClientID lock
			expiredSessions := s.sessionMgr.CleanExpiredSessions(now)
			for _, exp := range expiredSessions {
				if exp == nil {
					continue
				}
				mu := s.clientLock(exp.ClientID)
				mu.Lock()
				curSess, exists := s.sessionMgr.Get(exp.ClientID)
				if exists && curSess != exp {
					// A newer session was concurrently created for this ClientID; do not wipe it.
					mu.Unlock()
					continue
				}
				if exp.Inflight != nil {
					if cnt := exp.Inflight.Len(); cnt > 0 {
						s.inflightCount.Add(-int64(cnt))
					}
				}
				subs := exp.GetSubscriptions()
				s.cleanupExpiredSessionState(exp.ClientID, subs)
				mu.Unlock()
			}
			s.metrics.SetInflightCount(s.inflightCount.Load())
		}
	}
}

// SetClusterMesh connects a cluster mesh transport to this broker and seeds existing local routes.
func (s *Server) SetClusterMesh(mesh *cluster.ClusterMesh) {
	if mesh == nil {
		return
	}
	s.clusterMesh = mesh
	s.clusterRouter = mesh.Router()
	mesh.SetMetrics(s.metrics)
	if s.sessionMgr != nil && s.clusterRouter != nil {
		for _, rec := range s.sessionMgr.GetAllSubscriptions() {
			s.clusterRouter.AddLocalTopic(rec.Topic)
			if grp, _, isShared := trie.ParseSharedTopic(rec.Topic); isShared {
				s.clusterMesh.SetLocalSharedGroupOnline(grp, s.hasOnlineSharedMember(grp))
			}
		}
	}
}

// DeliverFromCluster dispatches an incoming cross-node cluster message to local subscribers.
func (s *Server) DeliverFromCluster(topic string, qos byte, payload []byte) {
	outPub := &protocol.PublishPacket{
		Topic:   topic,
		Payload: payload,
		QoS:     qos,
		Retain:  false,
	}
	s.dispatchPublishScoped(outPub, "", true, false, nil)
}

// DeliverPacketFromCluster dispatches a full PublishPacket received from cluster mesh (preserving properties and retain).
func (s *Server) DeliverPacketFromCluster(pkt *protocol.PublishPacket) {
	if pkt == nil {
		return
	}
	outPub := &protocol.PublishPacket{
		ProtocolLevel: pkt.ProtocolLevel,
		Topic:         pkt.Topic,
		Payload:       pkt.Payload,
		QoS:           pkt.QoS,
		Retain:        pkt.Retain,
		Properties:    pkt.Properties.CloneForForward(),
	}
	s.dispatchPublishScoped(outPub, "", true, false, nil)
}

// DeliverScopedFromCluster dispatches a forwarded PublishPacket to local regular subscribers
// and only the cluster-selected shared subscription groups.
func (s *Server) DeliverScopedFromCluster(pkt *protocol.PublishPacket, allowedSharedGroups []string) {
	if pkt == nil {
		return
	}
	var allowed map[string]bool
	if len(allowedSharedGroups) > 0 {
		allowed = make(map[string]bool, len(allowedSharedGroups))
		for _, g := range allowedSharedGroups {
			allowed[g] = true
		}
	}
	outPub := &protocol.PublishPacket{
		ProtocolLevel: pkt.ProtocolLevel,
		Topic:         pkt.Topic,
		Payload:       pkt.Payload,
		QoS:           pkt.QoS,
		Retain:        pkt.Retain,
		Properties:    pkt.Properties.CloneForForward(),
	}
	s.dispatchPublishScoped(outPub, "", true, true, allowed)
}

// SyncRetainedFromCluster applies a retained-message mutation broadcast from another cluster node.
func (s *Server) SyncRetainedFromCluster(pkt *protocol.PublishPacket, deleted bool) {
	if pkt == nil || pkt.Topic == "" || s.store == nil {
		return
	}
	if deleted || len(pkt.Payload) == 0 {
		_ = s.store.DeleteRetained(pkt.Topic)
	} else {
		_ = s.store.SetRetained(pkt.Topic, pkt)
	}
	s.updateRetainedMetric()
}

// ExportRetainedMessages returns all non-expired retained messages for cluster snapshot sync.
func (s *Server) ExportRetainedMessages() []*protocol.PublishPacket {
	if s.store == nil {
		return nil
	}
	msgs, err := s.store.GetAllRetained()
	if err != nil {
		return nil
	}
	return msgs
}

// Router returns the underlying topic router (useful for testing & stats).
func (s *Server) Router() *trie.Router {
	return s.router
}

// SessionManager returns the session manager.
func (s *Server) SessionManager() *session.SessionManager {
	return s.sessionMgr
}

// HookManager returns the hook manager.
func (s *Server) HookManager() *hook.Manager {
	return s.hookMgr
}

// SetPipeline attaches an industrial streaming pipeline (Kafka/MQ/TSDB).
func (s *Server) SetPipeline(p *pipeline.Pipeline) {
	s.pipeline = p
}

// Pipeline returns the active streaming pipeline, if any.
func (s *Server) Pipeline() *pipeline.Pipeline {
	return s.pipeline
}

// SetPipelineRouter sets the pipeline Router on the server.
func (s *Server) SetPipelineRouter(r *pipeline.Router) {
	s.pipelineRouter = r
}

// PipelineRouter returns the active pipeline Router instance.
func (s *Server) PipelineRouter() *pipeline.Router {
	return s.pipelineRouter
}

// ProcessPacket implements PacketDispatcher, allowing any TransportListener to hand decoded packets into the broker engine.
func (s *Server) ProcessPacket(conn ClientConn, ctx *ConnContext, pkt protocol.Packet) TransportAction {
	return s.handlePacket(conn, ctx, pkt)
}

// OnConnClosed implements PacketDispatcher, notifying the core engine to release client state.
func (s *Server) OnConnClosed(ctx *ConnContext, remoteAddr string, err error) {
	s.closeClient(ctx, remoteAddr, err)
}

// RegisterListener registers an external network transport listener into the manager.
func (s *Server) RegisterListener(l TransportListener) {
	s.ensureBackgroundLoops()
	s.listeners.Register(l)
	s.markReady()
}

// ListenerManager returns the transport listeners coordinator.
func (s *Server) ListenerManager() *ListenerManager {
	return s.listeners
}

// StartQUIC initializes and boots the MQTT over QUIC (RFC 9000 UDP) listener.
func (s *Server) StartQUIC(cfg QUICConfig) (*QUICListener, error) {
	ql, err := NewQUICListener(cfg)
	if err != nil {
		return nil, err
	}
	if err := ql.Start(s); err != nil {
		return nil, err
	}
	s.quicListener = ql
	s.listeners.Register(ql)
	s.ensureBackgroundLoops()
	s.markReady()
	return ql, nil
}

// QUICListener returns the active QUIC listener, if running.
func (s *Server) QUICListener() *QUICListener {
	return s.quicListener
}
