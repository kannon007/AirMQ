package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/panjf2000/gnet/v2"

	"mqtt/pkg/cluster"
	"mqtt/pkg/hook"
	"mqtt/pkg/limiter"
	"mqtt/pkg/metrics"
	"mqtt/pkg/pipeline"
	"mqtt/pkg/protocol"
	"mqtt/pkg/session"
	"mqtt/pkg/store"
	"mqtt/pkg/trie"
)

const (
	preAuthMaxPacketSize = 64 * 1024
	brokerTopicAliasMax  = 64
	brokerReceiveMax     = 1024
)

// Config configures the MQTT server engine.
type Config struct {
	Addr             string // e.g. "tcp://0.0.0.0:1883"
	Multicore        bool
	ReusePort        bool
	TCPKeepAlive     time.Duration
	HandshakeTimeout time.Duration // Max duration to wait for CONNECT packet (defaults to 10s)
	MaxPacketSize    uint32        // Max inbound MQTT packet size post-auth (defaults to 4MB)
	ConnLimit        limiter.ConnLimiterConfig
	PublishLimit     limiter.PublishLimiterConfig
	MetricsAddr      string // Optional dedicated Prometheus metrics HTTP address (e.g. ":8080")
}

type willTimerEntry struct {
	timer      *time.Timer
	cancelOnce sync.Once
	canceled   atomic.Bool
	pkt        *protocol.PublishPacket
	clientID   string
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

type tcpTransportListener struct {
	addr string
}

func (l *tcpTransportListener) Name() string                  { return "tcp" }
func (l *tcpTransportListener) Protocol() string              { return "tcp" }
func (l *tcpTransportListener) Addr() net.Addr                { return staticAddr{network: "tcp", address: l.addr} }
func (l *tcpTransportListener) Start(_ PacketDispatcher) error { return nil }
func (l *tcpTransportListener) Stop(_ context.Context) error  { return nil }

// Server is the high-performance MQTT Broker engine built atop gnet/v2.
type Server struct {
	gnet.BuiltinEventEngine
	eng             gnet.Engine
	cfg             Config
	router          *trie.Router
	sessionMgr      *session.SessionManager
	store           store.MessageStore
	hookMgr         *hook.Manager
	clusterMesh     *cluster.ClusterMesh
	clusterRouter   *cluster.ClusterRouter
	pipeline        *pipeline.Pipeline
	pipelineRouter  *pipeline.Router
	conns            sync.Map // clientID -> *clientEntry
	unauthedConns    sync.Map // gnet.Conn -> *ConnContext (Slowloris pre-auth timeout defense)
	pendingWills     sync.Map // clientID -> *willTimerEntry
	persistedSessIDs sync.Map // clientID -> struct{}
	stopHeartbeat   chan struct{}
	stopOnce        sync.Once
	tlsServer       *TLSServer
	wsServer        *WSServer
	quicListener    *QUICListener
	listeners       *ListenerManager
	metrics         *metrics.Registry
	connLimiter     *limiter.ConnLimiter
	pubLimiter      *limiter.PublishLimiter
	metricsServer   *http.Server
	startTime       time.Time
	tcpAddr         string
	clientSeq       atomic.Uint64
	internalSubs    sync.Map // string (subID) -> *InternalSubscription
	hasInternalSubs atomic.Bool
	internalSubSeq  atomic.Uint64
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
		router:         trie.NewRouter(nil),
		sessionMgr:     session.NewSessionManager(),
		store:          sStore,
		hookMgr:        hookMgr,
		clusterRouter:  cr,
		stopHeartbeat:  make(chan struct{}),
		listeners:      NewListenerManager(),
		metrics:        reg,
		connLimiter:    connLimiter,
		pubLimiter:     pubLimiter,
		pipelineRouter: pipeline.NewRouter(),
		startTime:      time.Now(),
		tcpAddr:        tcpAddr,
	}

	s.recoverSessions()

	if cfg.MetricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", reg.Handler())
		srv := &http.Server{
			Addr:    cfg.MetricsAddr,
			Handler: mux,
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

func (s *Server) maxInboundSize(ctx *ConnContext) int {
	if ctx != nil && !ctx.IsAuthed() {
		return preAuthMaxPacketSize
	}
	if s.cfg.MaxPacketSize > 0 {
		return int(s.cfg.MaxPacketSize)
	}
	return protocol.DefaultMaxPacketSize
}

func (s *Server) isClientOnline(clientID string) bool {
	_, ok := s.conns.Load(clientID)
	return ok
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
			s.router.Subscribe(topic, ps.ClientID, psub.QoS, opt)
		}
		s.sessionMgr.RestoreSession(sess)
		s.persistedSessIDs.Store(ps.ClientID, struct{}{})
	}
}

func (s *Server) persistSession(sess *session.Session) {
	if s.store == nil || sess == nil || sess.ClientID == "" {
		return
	}
	subs := sess.GetSubscriptions()
	opts := sess.GetSubscriptionOpts()
	ps := &store.PersistedSession{
		ClientID:       sess.ClientID,
		CleanSession:   sess.CleanSession,
		ExpiryInterval: sess.ExpiryInterval,
		Subscriptions:  make(map[string]store.PersistedSub, len(subs)),
	}
	if !sess.DisconnectedAt.IsZero() {
		ps.DisconnectedAt = sess.DisconnectedAt.Unix()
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
	s.persistedSessIDs.Store(sess.ClientID, struct{}{})
	_ = s.store.SaveSession(ps)
}

func (s *Server) cleanupExpiredSessionState(clientID string, subs map[string]byte) {
	s.persistedSessIDs.Delete(clientID)
	for topic := range subs {
		s.router.Unsubscribe(topic, clientID)
		if s.clusterMesh != nil {
			_ = s.clusterMesh.BroadcastRoute("", topic, 2)
		}
	}
	if s.store != nil {
		_ = s.store.ClearOffline(clientID)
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

// OnBoot captures the gnet engine instance.
func (s *Server) OnBoot(eng gnet.Engine) (action gnet.Action) {
	s.eng = eng
	if s.listeners != nil && s.tcpAddr != "" {
		hasTCP := false
		for _, l := range s.listeners.Listeners() {
			if l.Name() == "tcp" {
				hasTCP = true
				break
			}
		}
		if !hasTCP {
			s.listeners.Register(&tcpTransportListener{addr: s.tcpAddr})
		}
	}
	go s.startHeartbeatLoop()
	return gnet.None
}

// Stop gracefully shuts down the server.
func (s *Server) Stop(ctx context.Context) error {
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

	// Persist remaining inflight messages and sessions for active and disconnected persistent clients
	s.conns.Range(func(_, value any) bool {
		entry, ok := value.(*clientEntry)
		if !ok || entry == nil || entry.ctx == nil {
			return true
		}
		sess := entry.ctx.Session
		if sess != nil {
			willPersist := (entry.ctx.ProtocolLevel == protocol.V311 && !sess.CleanSession) ||
				(entry.ctx.ProtocolLevel == protocol.V50 && entry.ctx.SessionExpirySeconds > 0)
			if willPersist {
				expiry := entry.ctx.SessionExpirySeconds
				if entry.ctx.ProtocolLevel == protocol.V311 {
					expiry = 0xFFFFFFFF
				}
				s.drainInflightToOffline(sess, true)
				sess.SetDisconnected(time.Now(), expiry)
				s.persistSession(sess)
			}
		}
		return true
	})
	s.persistedSessIDs.Range(func(key, _ any) bool {
		cid, ok := key.(string)
		if !ok {
			return true
		}
		if sess, exists := s.sessionMgr.Get(cid); exists && sess != nil && !sess.CleanSession {
			s.drainInflightToOffline(sess, true)
			s.persistSession(sess)
		}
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
	var engErr error
	if err := s.eng.Validate(); err == nil {
		engErr = s.eng.Stop(ctx)
	}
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
	ticker := time.NewTicker(1 * time.Second)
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
				conn, ok := key.(gnet.Conn)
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

			// 2. KeepAlive eviction for authenticated active connections
			s.conns.Range(func(key, value any) bool {
				entry, ok := value.(*clientEntry)
				if !ok || entry.ctx == nil || entry.ctx.KeepAlive <= 0 {
					return true
				}
				// MQTT spec: 1.5 * KeepAlive
				timeout := (entry.ctx.KeepAlive * 3) / 2
				lastAct := entry.ctx.LastActive()
				if now.Sub(lastAct) > timeout {
					log.Printf("Client %s keepalive timeout (%v > %v), evicting", entry.ctx.ClientID, now.Sub(lastAct), timeout)
					_ = entry.conn.Close()
				}
				return true
			})

			// 3. Garbage collect expired MQTT sessions
			expiredSessions := s.sessionMgr.CleanExpiredSessions(now)
			for _, sess := range expiredSessions {
				s.cleanupExpiredSessionState(sess.ClientID, sess.GetSubscriptions())
			}
		}
	}
}

// Start boots up the gnet engine.
func (s *Server) Start() error {
	return gnet.Run(s, s.cfg.Addr,
		gnet.WithMulticore(s.cfg.Multicore),
		gnet.WithReusePort(s.cfg.ReusePort),
		gnet.WithTCPKeepAlive(s.cfg.TCPKeepAlive),
		gnet.WithTCPNoDelay(gnet.TCPNoDelay),
		gnet.WithSocketRecvBuffer(1024*1024),
		gnet.WithSocketSendBuffer(1024*1024),
		gnet.WithReadBufferCap(64*1024),
		gnet.WithWriteBufferCap(64*1024),
	)
}

// OnOpen is called when a new socket connects.
func (s *Server) OnOpen(c gnet.Conn) (out []byte, action gnet.Action) {
	s.metrics.IncConnActive("tcp")
	ctx := NewConnContext()
	ctx.connCounted.Store(true)
	c.SetContext(ctx)
	s.unauthedConns.Store(c, ctx)
	return nil, gnet.None
}

// OnClose is called when a socket is disconnected.
func (s *Server) OnClose(c gnet.Conn, err error) (action gnet.Action) {
	s.unauthedConns.Delete(c)
	ctx, ok := c.Context().(*ConnContext)
	if ok && ctx != nil {
		s.closeClient(ctx, c.RemoteAddr().String(), err)
	}
	return gnet.None
}

func (s *Server) releaseConnMetric(ctx *ConnContext) {
	if ctx != nil && ctx.connCounted.CompareAndSwap(true, false) {
		s.metrics.DecConnActive(ctx.Transport)
	}
}

func (s *Server) publishWill(willPub *protocol.PublishPacket, senderID string) {
	if willPub == nil {
		return
	}
	if willPub.Retain {
		if len(willPub.Payload) == 0 {
			_ = s.store.DeleteRetained(willPub.Topic)
			if s.clusterMesh != nil {
				_ = s.clusterMesh.BroadcastRetained(willPub, true)
			}
		} else {
			_ = s.store.SetRetained(willPub.Topic, willPub)
			if s.clusterMesh != nil {
				_ = s.clusterMesh.BroadcastRetained(willPub, false)
			}
		}
	}
	if s.pipeline != nil {
		s.pipeline.IngestDirect(senderID, willPub.Topic, willPub.Payload, willPub.QoS)
	}
	if s.clusterRouter != nil {
		_ = s.clusterRouter.RoutePublishToCluster(willPub)
	}
	s.dispatchPublish(willPub, senderID)
}

func (s *Server) drainInflightToOffline(sess *session.Session, includePubrel bool) {
	if sess == nil || sess.Inflight == nil || s.store == nil {
		return
	}
	now := time.Now()
	drained := sess.Inflight.DrainAll()
	for _, inf := range drained {
		if inf == nil {
			continue
		}
		if !inf.ExpiryTime.IsZero() && now.After(inf.ExpiryTime) {
			sess.PacketIDs.Release(inf.PacketID)
			continue
		}
		if inf.PubrelSent && !includePubrel {
			// Keep PUBREL-in-progress entry in memory so reconnect can resend PUBREL
			_ = sess.Inflight.Push(inf)
			continue
		}
		sess.PacketIDs.Release(inf.PacketID)
		if inf.Packet != nil {
			cp := store.ClonePublishForStorage(inf.Packet)
			if !inf.ExpiryTime.IsZero() {
				rem := uint32(inf.ExpiryTime.Sub(now).Seconds())
				if rem == 0 {
					rem = 1
				}
				if cp.Properties == nil {
					cp.Properties = &protocol.Properties{}
				}
				cp.Properties.MessageExpiryInterval = &rem
			}
			_ = s.store.StoreOffline(sess.ClientID, cp)
		}
	}
}

func (s *Server) closeClient(ctx *ConnContext, remoteAddr string, err error) {
	if ctx == nil {
		return
	}
	if !ctx.closedOnce.CompareAndSwap(false, true) {
		return
	}
	s.releaseConnMetric(ctx)

	if ctx.ClientID == "" {
		return
	}

	if ctx.CleanDisconnect {
		s.metrics.IncDisconnect("clean")
	} else if err != nil && strings.Contains(strings.ToLower(err.Error()), "timeout") {
		s.metrics.IncDisconnect("timeout")
	} else {
		s.metrics.IncDisconnect("error")
	}

	hookCtx := hook.NewClientContext(ctx.ClientID, ctx.Username, remoteAddr)
	if ctx.evicted.Load() {
		s.hookMgr.FireDisconnect(hookCtx, err)
		return
	}

	if s.pubLimiter != nil {
		s.pubLimiter.Remove(ctx.ClientID)
	}
	if ctx.entry != nil {
		s.conns.CompareAndDelete(ctx.ClientID, ctx.entry)
	} else {
		s.conns.Delete(ctx.ClientID)
	}
	s.hookMgr.FireDisconnect(hookCtx, err)

	// LWT (Last Will and Testament) execution on abnormal disconnect
	if !ctx.CleanDisconnect && ctx.WillTopic != "" {
		var willDelay uint32
		if ctx.WillProperties != nil && ctx.WillProperties.WillDelayInterval != nil {
			willDelay = *ctx.WillProperties.WillDelayInterval
		}
		willPub := &protocol.PublishPacket{
			Topic:      ctx.WillTopic,
			Payload:    append([]byte(nil), ctx.WillMessage...),
			QoS:        ctx.WillQoS,
			Retain:     ctx.WillRetain,
			Properties: ctx.WillProperties.CloneForForward(),
		}
		ctx.WillTopic = "" // Prevent duplicate firing

		if ctx.ProtocolLevel == protocol.V50 && willDelay > 0 && ctx.SessionExpirySeconds > 0 {
			if ctx.SessionExpirySeconds < willDelay {
				willDelay = ctx.SessionExpirySeconds
			}
			clientID := ctx.ClientID
			entry := &willTimerEntry{
				pkt:      willPub,
				clientID: clientID,
			}
			if oldVal, loaded := s.pendingWills.LoadAndDelete(clientID); loaded {
				if oldEntry, ok := oldVal.(*willTimerEntry); ok {
					oldEntry.Cancel()
				}
			}
			entry.timer = time.AfterFunc(time.Duration(willDelay)*time.Second, func() {
				if entry.canceled.Load() {
					return
				}
				if cur, ok := s.pendingWills.Load(clientID); ok && cur == entry {
					s.pendingWills.Delete(clientID)
				}
				s.publishWill(willPub, clientID)
			})
			s.pendingWills.Store(clientID, entry)
		} else {
			s.publishWill(willPub, ctx.ClientID)
		}
	}

	// MQTT session lifecycle handling on disconnect
	if ctx.Session != nil {
		willPersist := (ctx.ProtocolLevel == protocol.V311 && !ctx.Session.CleanSession) ||
			(ctx.ProtocolLevel == protocol.V50 && ctx.SessionExpirySeconds > 0)
		if willPersist {
			expiry := ctx.SessionExpirySeconds
			if ctx.ProtocolLevel == protocol.V311 {
				expiry = 0xFFFFFFFF
			}
			ctx.Session.SetDisconnected(time.Now(), expiry)
			s.persistSession(ctx.Session)
		} else {
			subs := ctx.Session.GetSubscriptions()
			s.sessionMgr.Delete(ctx.ClientID)
			s.cleanupExpiredSessionState(ctx.ClientID, subs)
		}
	}
}

func (s *Server) fastDispatchQoS0(ctx *ConnContext, topic string, payload []byte, v3WireOwned []byte) {
	if s.hasInternalSubs.Load() {
		s.notifyInternalSubscribers(topic, payload)
	}
	subscribers := s.router.MatchWithFilter(topic, s.isClientOnline)
	if len(subscribers) == 0 {
		return
	}

	var cachedV3 []byte
	var cachedV5 []byte

	for _, sub := range subscribers {
		if sub.NoLocal && sub.ClientID == ctx.ClientID {
			continue
		}
		entryVal, ok := s.conns.Load(sub.ClientID)
		if !ok {
			continue
		}
		entry, ok := entryVal.(*clientEntry)
		if !ok || entry == nil || entry.conn == nil {
			continue
		}

		subProto := protocol.V311
		if entry.ctx != nil && entry.ctx.ProtocolLevel != 0 {
			subProto = entry.ctx.ProtocolLevel
		}

		var wireBytes []byte
		if subProto == protocol.V50 {
			if len(sub.MatchedSubIDs) > 0 {
				outPub := &protocol.PublishPacket{
					ProtocolLevel: protocol.V50,
					Topic:         topic,
					Payload:       payload,
					QoS:           protocol.QoS0,
					Properties: &protocol.Properties{
						SubscriptionIdentifiers: append([]int(nil), sub.MatchedSubIDs...),
					},
				}
				wireBytes, _ = outPub.Encode()
			} else {
				if cachedV5 == nil {
					outPub := &protocol.PublishPacket{
						ProtocolLevel: protocol.V50,
						Topic:         topic,
						Payload:       payload,
						QoS:           protocol.QoS0,
					}
					cachedV5, _ = outPub.Encode()
				}
				wireBytes = cachedV5
			}
		} else {
			if v3WireOwned != nil {
				wireBytes = v3WireOwned
			} else {
				if cachedV3 == nil {
					outPub := &protocol.PublishPacket{
						ProtocolLevel: protocol.V311,
						Topic:         topic,
						Payload:       payload,
						QoS:           protocol.QoS0,
					}
					cachedV3, _ = outPub.Encode()
				}
				wireBytes = cachedV3
			}
		}

		if len(wireBytes) == 0 {
			continue
		}
		if entry.ctx != nil && entry.ctx.MaxPacketSize > 0 && uint32(len(wireBytes)) > entry.ctx.MaxPacketSize {
			continue
		}
		_, _ = entry.conn.Write(wireBytes)
		s.metrics.IncMsgSent(0)
		s.metrics.AddBytesSent(len(wireBytes))
	}
}

// OnTraffic handles stream parsing and packet routing.
func (s *Server) OnTraffic(c gnet.Conn) (action gnet.Action) {
	ctx := c.Context().(*ConnContext)
	if ctx.closing.Load() {
		return gnet.Close
	}
	ctx.Touch()

	buffered := c.InboundBuffered()
	if buffered < 2 {
		return gnet.None
	}

	buf, err := c.Peek(buffered)
	if err != nil {
		return gnet.None
	}

	offset := 0
	for offset < len(buf) {
		maxIn := s.maxInboundSize(ctx)

		// Fast-Path: Safe direct wire forwarding for authenticated V3.1.1 QoS 0 PUBLISH
		if ctx.IsAuthed() && (buf[offset]>>4) == protocol.PUBLISH {
			flags := buf[offset] & 0x0F
			dup := (flags & 0x08) != 0
			qos := (flags >> 1) & 0x03
			retain := (flags & 0x01) != 0

			if !dup && qos == protocol.QoS0 && !retain &&
				!s.hookMgr.HasPublishHooks() && !s.hookMgr.HasAuthorizeHooks() && !s.hookMgr.HasDeliveredHooks() &&
				s.clusterRouter == nil && ctx.ProtocolLevel != protocol.V50 {
				remLen, varByteLen, err := protocol.DecodeRemainingLength(buf[offset+1:])
				if err == nil && varByteLen > 0 {
					totalLen := 1 + varByteLen + remLen
					if totalLen > maxIn {
						log.Printf("Client %s packet size %d exceeded max %d", ctx.ClientID, totalLen, maxIn)
						if offset > 0 {
							_, _ = c.Discard(offset)
						}
						return gnet.Close
					}
					if offset+totalLen <= len(buf) {
						if remLen >= 2 {
							topicStart := offset + 1 + varByteLen
							topicLen := int(binary.BigEndian.Uint16(buf[topicStart:]))
							if 2+topicLen <= remLen {
								topicBytes := buf[topicStart+2 : topicStart+2+topicLen]
								if !protocol.ValidatePublishTopic(pipeline.BytesToString(topicBytes)) {
									if offset > 0 {
										_, _ = c.Discard(offset)
									}
									return gnet.Close
								}
								if s.pubLimiter != nil && !s.pubLimiter.Allow(ctx.ClientID) {
									s.metrics.IncRateLimitDropped("publish")
									offset += totalLen
									continue
								}
								payloadStart := topicStart + 2 + topicLen
								payloadBytes := buf[payloadStart : offset+totalLen]

								ownedTopic := string(topicBytes)
								ownedPayload := append([]byte(nil), payloadBytes...)
								mutated := false

								// Idiomatic Go Pipeline
								if s.pipelineRouter != nil && s.pipelineRouter.HasPipelines() {
									pipeMsg := pipeline.AcquireMessage()
									pipeMsg.ClientID = ctx.ClientID
									pipeMsg.Username = ctx.Username
									pipeMsg.Topic = ownedTopic
									pipeMsg.Payload = ownedPayload
									pipeMsg.QoS = 0

									err := s.pipelineRouter.Process(context.Background(), pipeMsg)
									if err == nil {
										if pipeMsg.Topic != ownedTopic || !bytes.Equal(pipeMsg.Payload, ownedPayload) {
											ownedTopic = pipeMsg.Topic
											ownedPayload = append([]byte(nil), pipeMsg.Payload...)
											mutated = true
										}
									}
									pipeline.ReleaseMessage(pipeMsg)

									if err != nil {
										offset += totalLen
										continue
									}
								}

								s.metrics.IncMsgReceived(0)
								s.metrics.AddBytesReceived(totalLen)
								if s.pipeline != nil {
									s.pipeline.IngestDirect(ctx.ClientID, ownedTopic, ownedPayload, 0)
								}
								var v3WireOwned []byte
								if !mutated {
									v3WireOwned = make([]byte, totalLen)
									copy(v3WireOwned, buf[offset:offset+totalLen])
								}
								s.fastDispatchQoS0(ctx, ownedTopic, ownedPayload, v3WireOwned)
								offset += totalLen
								continue
							}
						}
					} else {
						// Incomplete packet in stream, wait for more data
						break
					}
				}
			}
		}

		pkt, consumed, err := protocol.DecodePacketLimit(buf[offset:], maxIn, ctx.ProtocolLevel)
		if err != nil {
			log.Printf("Packet decode error: %v, closing connection", err)
			if offset > 0 {
				_, _ = c.Discard(offset)
			}
			if errors.Is(err, protocol.ErrPacketTooLarge) && ctx.IsAuthed() && ctx.ProtocolLevel == protocol.V50 {
				return s.sendV5DisconnectAndClose(NewGnetClientConn(c), ctx, protocol.ReasonPacketTooLarge)
			}
			return gnet.Close
		}
		if consumed == 0 || pkt == nil {
			break
		}
		offset += consumed

		connWrapper := NewGnetClientConn(c)
		act := s.handlePacket(connWrapper, ctx, pkt)
		if act != gnet.None {
			_, _ = c.Discard(offset)
			return act
		}
	}

	if offset > 0 {
		_, _ = c.Discard(offset)
	}
	return gnet.None
}

func (s *Server) writeAndClose(c ClientConn, ctx *ConnContext, data []byte) gnet.Action {
	if ctx != nil {
		ctx.closing.Store(true)
	}
	if len(data) > 0 {
		_ = c.WriteAndClose(data)
	} else {
		_ = c.Close()
	}
	if _, isGnet := c.(*gnetClientConn); isGnet {
		return gnet.None
	}
	return gnet.Close
}

func (s *Server) sendV5DisconnectAndClose(c ClientConn, ctx *ConnContext, reason byte) gnet.Action {
	if ctx != nil && ctx.ProtocolLevel == protocol.V50 {
		disc := &protocol.DisconnectPacket{
			ReasonCode: reason,
		}
		data, _ := disc.Encode()
		return s.writeAndClose(c, ctx, data)
	}
	if ctx != nil {
		ctx.closing.Store(true)
	}
	_ = c.Close()
	return gnet.Close
}

func mapConnectRejectReason(protoLevel byte, code byte) (byte, byte) {
	if protoLevel == protocol.V50 {
		switch code {
		case 0:
			return 0, protocol.ReasonNotAuthorized
		case protocol.CodeBadUsernameOrPassword:
			return code, protocol.ReasonBadUserOrPassword
		case protocol.CodeNotAuthorized:
			return code, protocol.ReasonNotAuthorized
		case protocol.CodeIdentifierRejected:
			return code, protocol.ReasonClientIdentifierNotValid
		default:
			if code >= 0x80 {
				return code, code
			}
			return code, protocol.ReasonNotAuthorized
		}
	}
	if code == 0 {
		return protocol.CodeNotAuthorized, protocol.ReasonNotAuthorized
	}
	return code, code
}

func (s *Server) handlePacket(c ClientConn, ctx *ConnContext, pkt protocol.Packet) gnet.Action {
	if ctx != nil && ctx.closing.Load() {
		return gnet.Close
	}
	if !ctx.IsAuthed() {
		switch p := pkt.(type) {
		case *protocol.ConnectPacket:
			return s.handleConnect(c, ctx, p)
		case *protocol.AuthPacket:
			if ctx.ProtocolLevel == protocol.V50 && ctx.GetAuthMethod() != "" {
				return s.handleAuth(c, ctx, p)
			}
			return gnet.Close
		default:
			return gnet.Close
		}
	}

	switch p := pkt.(type) {
	case *protocol.ConnectPacket:
		return s.handleConnect(c, ctx, p)
	case *protocol.PublishPacket:
		return s.handlePublish(c, ctx, p)
	case *protocol.PubackPacket:
		return s.handlePuback(c, ctx, p)
	case *protocol.PubrecPacket:
		return s.handlePubrec(c, ctx, p)
	case *protocol.PubrelPacket:
		return s.handlePubrel(c, ctx, p)
	case *protocol.PubcompPacket:
		return s.handlePubcomp(c, ctx, p)
	case *protocol.SubscribePacket:
		return s.handleSubscribe(c, ctx, p)
	case *protocol.UnsubscribePacket:
		return s.handleUnsubscribe(c, ctx, p)
	case *protocol.PingreqPacket:
		resp := &protocol.PingrespPacket{}
		data, _ := resp.Encode()
		_, _ = c.Write(data)
	case *protocol.DisconnectPacket:
		return s.handleDisconnect(c, ctx, p)
	case *protocol.AuthPacket:
		return s.handleAuth(c, ctx, p)
	}
	return gnet.None
}

func (s *Server) handleConnect(c ClientConn, ctx *ConnContext, p *protocol.ConnectPacket) gnet.Action {
	// Reject duplicate CONNECT packets per MQTT-3.1.0-2
	if ctx.IsAuthed() {
		return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
	}

	ctx.ProtocolLevel = p.ProtocolLevel

	// Rate limiting on incoming connections
	if s.connLimiter != nil && !s.connLimiter.Allow(c.RemoteAddr().String()) {
		s.metrics.IncRateLimitDropped("conn")
		s.metrics.IncConnect("rejected")
		return gnet.Close
	}

	// Validate Will parameters if WillFlag is set
	if p.WillFlag {
		if p.WillQoS > protocol.QoS2 || !protocol.ValidatePublishTopic(p.WillTopic) {
			s.metrics.IncConnect("rejected")
			reason := protocol.ReasonTopicNameInvalid
			if p.WillQoS > protocol.QoS2 {
				reason = protocol.ReasonQoSNotSupported
			}
			connack := &protocol.ConnackPacket{
				ProtocolLevel: p.ProtocolLevel,
				ReturnCode:    protocol.CodeUnacceptableProtocolVersion,
				ReasonCode:    reason,
			}
			data, _ := connack.Encode()
			return s.writeAndClose(c, ctx, data)
		}
	}

	// Handle empty ClientID
	if p.ClientID == "" {
		if p.ProtocolLevel == protocol.V50 || (p.ProtocolLevel == protocol.V311 && p.CleanSession) {
			p.ClientID = fmt.Sprintf("auto-%d-%d", time.Now().UnixNano(), s.clientSeq.Add(1))
			ctx.AssignedClientID = true
		} else {
			s.metrics.IncConnect("rejected")
			connack := &protocol.ConnackPacket{
				ProtocolLevel: p.ProtocolLevel,
				ReturnCode:    protocol.CodeIdentifierRejected,
				ReasonCode:    protocol.ReasonClientIdentifierNotValid,
			}
			data, _ := connack.Encode()
			return s.writeAndClose(c, ctx, data)
		}
	}

	// Will configuration
	if p.WillFlag {
		ctx.WillTopic = p.WillTopic
		ctx.WillMessage = p.WillMessage
		ctx.WillQoS = p.WillQoS
		ctx.WillRetain = p.WillRetain
		ctx.WillProperties = p.WillProperties
	}

	// MQTT 5.0 properties from CONNECT
	if p.Properties != nil {
		if p.Properties.SessionExpiryInterval != nil {
			ctx.SessionExpirySeconds = *p.Properties.SessionExpiryInterval
		}
		if p.Properties.MaximumPacketSize != nil {
			ctx.MaxPacketSize = *p.Properties.MaximumPacketSize
		}
		if p.Properties.ReceiveMaximum != nil {
			ctx.SetClientReceiveMax(*p.Properties.ReceiveMaximum)
		}
		if p.ProtocolLevel == protocol.V50 && p.Properties.AuthenticationMethod != "" {
			ctx.SetAuthMethod(p.Properties.AuthenticationMethod)
		}
	}
	if p.ProtocolLevel == protocol.V311 && !p.CleanSession {
		ctx.SessionExpirySeconds = 0xFFFFFFFF
	}
	ctx.InitialSessionExpiry = ctx.SessionExpirySeconds

	hookCtx := hook.NewClientContext(p.ClientID, p.Username, c.RemoteAddr().String())
	allowed, code, err := s.hookMgr.FireConnect(hookCtx, p)
	if err != nil || !allowed {
		s.metrics.IncConnect("auth_failed")
		retCode, reasonCode := mapConnectRejectReason(p.ProtocolLevel, code)
		connack := &protocol.ConnackPacket{
			ProtocolLevel: p.ProtocolLevel,
			ReturnCode:    retCode,
			ReasonCode:    reasonCode,
		}
		data, _ := connack.Encode()
		return s.writeAndClose(c, ctx, data)
	}

	s.metrics.IncConnect("success")

	// Cancel any pending delayed Will timer for this ClientID upon reconnect
	if val, loaded := s.pendingWills.LoadAndDelete(p.ClientID); loaded {
		if entry, ok := val.(*willTimerEntry); ok {
			entry.Cancel()
		}
	}

	cleanStart := p.CleanStart
	if p.ProtocolLevel == protocol.V311 {
		cleanStart = p.CleanSession
	}
	willPersist := (p.ProtocolLevel == protocol.V311 && !p.CleanSession) ||
		(p.ProtocolLevel == protocol.V50 && ctx.SessionExpirySeconds > 0)

	// Clean old router/store state if cleanStart or old session already expired
	if oldSess, ok := s.sessionMgr.Get(p.ClientID); ok {
		if cleanStart || oldSess.IsExpired(time.Now()) {
			s.cleanupExpiredSessionState(p.ClientID, oldSess.GetSubscriptions())
		}
	} else if cleanStart {
		s.cleanupExpiredSessionState(p.ClientID, nil)
	}

	// Evict existing connection with duplicate ClientID safely
	if oldVal, ok := s.conns.Load(p.ClientID); ok {
		if oldEntry, ok := oldVal.(*clientEntry); ok && oldEntry != nil && oldEntry.ctx != nil {
			oldEntry.ctx.evicted.Store(true)
			if oldEntry.ctx.ProtocolLevel == protocol.V50 {
				disc := &protocol.DisconnectPacket{ReasonCode: protocol.ReasonSessionTakenOver}
				if d, err := disc.Encode(); err == nil {
					_ = oldEntry.conn.WriteAndClose(d)
				} else {
					_ = oldEntry.conn.Close()
				}
			} else {
				_ = oldEntry.conn.Close()
			}
		}
	}

	sess, sessionPresent := s.sessionMgr.AcquireSession(p.ClientID, cleanStart, willPersist, ctx.SessionExpirySeconds)
	ctx.ClientID = p.ClientID
	ctx.Username = p.Username
	ctx.KeepAlive = time.Duration(p.KeepAlive) * time.Second
	ctx.Session = sess
	ctx.SetAuthed(true)
	if gc, ok := c.(*gnetClientConn); ok {
		s.unauthedConns.Delete(gc.RawConn())
	}

	entry := &clientEntry{conn: c, ctx: ctx}
	ctx.entry = entry
	s.conns.Store(p.ClientID, entry)

	if willPersist {
		s.persistSession(sess)
	}

	// Send CONNACK
	connack := &protocol.ConnackPacket{
		ProtocolLevel:  p.ProtocolLevel,
		SessionPresent: sessionPresent,
		ReturnCode:     0,
		ReasonCode:     protocol.ReasonSuccess,
	}
	if p.ProtocolLevel == protocol.V50 {
		wAvail := byte(1)
		sAvail := byte(1)
		subIDAvail := byte(1)
		topicAliasMax := uint16(brokerTopicAliasMax)
		recvMax := uint16(brokerReceiveMax)
		props := protocol.Properties{
			WildcardSubscriptionAvailable:   &wAvail,
			SharedSubscriptionAvailable:     &sAvail,
			SubscriptionIdentifierAvailable: &subIDAvail,
			TopicAliasMaximum:               &topicAliasMax,
			ReceiveMaximum:                  &recvMax,
		}
		if ctx.AssignedClientID {
			props.AssignedClientIdentifier = p.ClientID
		}
		if authM := ctx.GetAuthMethod(); authM != "" {
			props.AuthenticationMethod = authM
		}
		if s.cfg.MaxPacketSize > 0 {
			maxPkt := s.cfg.MaxPacketSize
			props.MaximumPacketSize = &maxPkt
		}
		connack.Properties = &props
	}

	data, _ := connack.Encode()
	_, _ = c.Write(data)

	// Replay inflight and offline messages only when resuming an existing session
	if sessionPresent {
		now := time.Now()
		if sess.Inflight != nil {
			for _, inflight := range sess.Inflight.GetPending() {
				if inflight == nil {
					continue
				}
				if !inflight.ExpiryTime.IsZero() && now.After(inflight.ExpiryTime) {
					sess.Inflight.Ack(inflight.PacketID)
					sess.PacketIDs.Release(inflight.PacketID)
					continue
				}
				if inflight.PubrelSent {
					pubrel := &protocol.PubrelPacket{
						PacketID:   inflight.PacketID,
						ReasonCode: protocol.ReasonSuccess,
					}
					inflight.Retries++
					if enc, err := pubrel.Encode(); err == nil {
						_, _ = c.Write(enc)
					}
					continue
				}
				if inflight.Packet != nil {
					pktCopy := *inflight.Packet
					pktCopy.ProtocolLevel = ctx.ProtocolLevel
					pktCopy.Dup = true
					pktCopy.Properties = inflight.Packet.Properties.CloneForForward()
					if !inflight.ExpiryTime.IsZero() {
						rem := uint32(inflight.ExpiryTime.Sub(now).Seconds())
						if rem == 0 {
							rem = 1
						}
						if pktCopy.Properties == nil {
							pktCopy.Properties = &protocol.Properties{}
						}
						pktCopy.Properties.MessageExpiryInterval = &rem
					}
					inflight.Retries++
					if enc, err := pktCopy.Encode(); err == nil {
						if ctx.MaxPacketSize > 0 && uint32(len(enc)) > ctx.MaxPacketSize {
							continue
						}
						_, _ = c.Write(enc)
					}
				}
			}
		}

		if s.store != nil {
			offlineMsgs, err := s.store.FetchOffline(p.ClientID)
			if err == nil && len(offlineMsgs) > 0 {
				s.deliverOfflineSlice(entry, offlineMsgs)
			}
		}
	} else if s.store != nil {
		_ = s.store.ClearOffline(p.ClientID)
		if !willPersist {
			_ = s.store.DeleteSession(p.ClientID)
		}
	}

	return gnet.None
}

func expiryTimeFromProps(props *protocol.Properties, now time.Time) time.Time {
	if props != nil && props.MessageExpiryInterval != nil && *props.MessageExpiryInterval > 0 {
		return now.Add(time.Duration(*props.MessageExpiryInterval) * time.Second)
	}
	return time.Time{}
}

func isPacketExpired(expiryTime time.Time, now time.Time) bool {
	return !expiryTime.IsZero() && now.After(expiryTime)
}

func (s *Server) deliverOfflineSlice(entry *clientEntry, msgs []*protocol.PublishPacket) {
	if entry == nil || entry.ctx == nil || entry.ctx.Session == nil {
		return
	}
	sess := entry.ctx.Session
	rm := entry.ctx.GetClientReceiveMax()
	now := time.Now()

	for i, msg := range msgs {
		if msg == nil {
			continue
		}
		if rm > 0 && sess.Inflight.Len() >= int(rm) {
			for _, remMsg := range msgs[i:] {
				_ = s.store.StoreOffline(entry.ctx.ClientID, remMsg)
			}
			entry.ctx.hasOfflineOverflow.Store(true)
			break
		}
		outPub := &protocol.PublishPacket{
			ProtocolLevel: entry.ctx.ProtocolLevel,
			Topic:         msg.Topic,
			Payload:       msg.Payload,
			QoS:           msg.QoS,
			Retain:        msg.Retain,
			Properties:    msg.Properties.CloneForForward(),
		}
		expTime := expiryTimeFromProps(outPub.Properties, now)
		if outPub.QoS > protocol.QoS0 {
			outPub.PacketID = 1
			encCheck, err := outPub.Encode()
			if err != nil {
				continue
			}
			if entry.ctx.MaxPacketSize > 0 && uint32(len(encCheck)) > entry.ctx.MaxPacketSize {
				continue
			}
			pid, err := sess.PacketIDs.Allocate()
			if err != nil {
				for _, remMsg := range msgs[i:] {
					_ = s.store.StoreOffline(entry.ctx.ClientID, remMsg)
				}
				entry.ctx.hasOfflineOverflow.Store(true)
				break
			}
			outPub.PacketID = pid
			_ = sess.Inflight.Push(&session.InflightMessage{
				PacketID:   pid,
				Packet:     outPub,
				Timestamp:  now,
				ExpiryTime: expTime,
			})
			if enc, err := outPub.Encode(); err == nil {
				_, _ = entry.conn.Write(enc)
				s.metrics.IncMsgSent(outPub.QoS)
				s.metrics.AddBytesSent(len(enc))
			}
		} else {
			if enc, err := outPub.Encode(); err == nil {
				if entry.ctx.MaxPacketSize > 0 && uint32(len(enc)) > entry.ctx.MaxPacketSize {
					continue
				}
				_, _ = entry.conn.Write(enc)
				s.metrics.IncMsgSent(0)
				s.metrics.AddBytesSent(len(enc))
			}
		}
	}
}

func (s *Server) flushPendingOffline(ctx *ConnContext) {
	if ctx == nil || ctx.ClientID == "" || s.store == nil {
		return
	}
	if !ctx.hasOfflineOverflow.Swap(false) {
		return
	}
	val, ok := s.conns.Load(ctx.ClientID)
	if !ok {
		return
	}
	entry, ok := val.(*clientEntry)
	if !ok || entry == nil || entry.ctx != ctx {
		return
	}
	msgs, err := s.store.FetchOffline(ctx.ClientID)
	if err != nil || len(msgs) == 0 {
		return
	}
	s.deliverOfflineSlice(entry, msgs)
}

func (s *Server) handlePublish(c ClientConn, ctx *ConnContext, p *protocol.PublishPacket) gnet.Action {
	// MQTT 5.0 [MQTT-3.3.4-6]: Client PUBLISH MUST NOT include Subscription Identifier
	if ctx.ProtocolLevel == protocol.V50 && p.Properties != nil &&
		(p.Properties.SubscriptionIdentifier != nil || len(p.Properties.SubscriptionIdentifiers) > 0) {
		return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
	}

	// MQTT 5.0 Topic Alias resolution & validation
	if ctx.ProtocolLevel == protocol.V50 && p.Properties != nil && p.Properties.TopicAlias != nil {
		alias := *p.Properties.TopicAlias
		if alias == 0 || alias > brokerTopicAliasMax {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonTopicAliasInvalid)
		}
		if p.Topic != "" {
			if !protocol.ValidatePublishTopic(p.Topic) {
				return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonTopicNameInvalid)
			}
			ctx.SetTopicAlias(alias, p.Topic)
		} else {
			resolved, ok := ctx.ResolveTopicAlias(alias)
			if !ok || resolved == "" {
				return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
			}
			p.Topic = resolved
		}
	}

	// Topic validation: PUBLISH topic MUST NOT contain wildcards (+ or #), null bytes, or be empty
	if !protocol.ValidatePublishTopic(p.Topic) {
		log.Printf("Client %s sent invalid PUBLISH topic: %s", ctx.ClientID, p.Topic)
		if ctx.ProtocolLevel == protocol.V50 {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonTopicNameInvalid)
		}
		return gnet.Close
	}

	// Rate limiting on incoming publish
	if s.pubLimiter != nil && !s.pubLimiter.Allow(ctx.ClientID) {
		s.metrics.IncRateLimitDropped("publish")
		if ctx.ProtocolLevel == protocol.V50 {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonQuotaExceeded)
		}
		return gnet.None
	}

	s.metrics.IncMsgReceived(p.QoS)
	s.metrics.AddBytesReceived(len(p.Payload))

	if s.hookMgr != nil && s.hookMgr.HasAuthorizeHooks() {
		hookCtx := hook.NewClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String())
		allow, err := s.hookMgr.FireAuthorize(hookCtx, hook.AuthActionPublish, p.Topic)
		if err != nil || !allow {
			if p.QoS == protocol.QoS1 && ctx.ProtocolLevel == protocol.V50 {
				puback := &protocol.PubackPacket{
					PacketID:   p.PacketID,
					ReasonCode: protocol.ReasonNotAuthorized,
				}
				data, _ := puback.Encode()
				_, _ = c.Write(data)
			} else if p.QoS == protocol.QoS2 && ctx.ProtocolLevel == protocol.V50 {
				pubrec := &protocol.PubrecPacket{
					PacketID:   p.PacketID,
					ReasonCode: protocol.ReasonNotAuthorized,
				}
				data, _ := pubrec.Encode()
				_, _ = c.Write(data)
			}
			return gnet.None
		}
	}

	if s.hookMgr != nil && s.hookMgr.HasPublishHooks() {
		hookCtx := hook.NewClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String())
		drop, err := s.hookMgr.FirePublish(hookCtx, p)
		if err != nil || drop {
			return gnet.None
		}
	}

	// Idiomatic Go Pipeline
	if s.pipelineRouter != nil && s.pipelineRouter.HasPipelines() {
		pipeMsg := pipeline.AcquireMessage()
		pipeMsg.ClientID = ctx.ClientID
		pipeMsg.Username = ctx.Username
		pipeMsg.Topic = p.Topic
		pipeMsg.Payload = p.Payload
		pipeMsg.QoS = p.QoS

		err := s.pipelineRouter.Process(context.Background(), pipeMsg)
		p.Topic = pipeMsg.Topic
		p.Payload = pipeMsg.Payload
		pipeline.ReleaseMessage(pipeMsg)

		if err != nil {
			if errors.Is(err, pipeline.ErrUnauthorized) && p.QoS == protocol.QoS1 {
				puback := &protocol.PubackPacket{
					PacketID:   p.PacketID,
					ReasonCode: protocol.ReasonNotAuthorized,
				}
				data, _ := puback.Encode()
				_, _ = c.Write(data)
			}
			return gnet.None
		}
	}

	// QoS 1 response: Send PUBACK immediately
	if p.QoS == protocol.QoS1 {
		puback := &protocol.PubackPacket{
			PacketID:   p.PacketID,
			ReasonCode: protocol.ReasonSuccess,
		}
		data, _ := puback.Encode()
		_, _ = c.Write(data)
	}

	// QoS 2 response: Enforce ReceiveMaximum, store incoming and reply PUBREC, wait for PUBREL before dispatching
	if p.QoS == protocol.QoS2 {
		if !ctx.TrackInboundQoS2(p.PacketID, brokerReceiveMax) {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonReceiveMaximumExceeded)
		}
		if ctx.Session != nil {
			ctx.Session.AddQoS2Incoming(p.PacketID, p)
		}
		pubrec := &protocol.PubrecPacket{
			PacketID:   p.PacketID,
			ReasonCode: protocol.ReasonSuccess,
		}
		data, _ := pubrec.Encode()
		_, _ = c.Write(data)
		return gnet.None
	}

	// Handle Retained message
	if p.Retain {
		if len(p.Payload) == 0 {
			_ = s.store.DeleteRetained(p.Topic)
			if s.clusterMesh != nil {
				_ = s.clusterMesh.BroadcastRetained(p, true)
			}
		} else {
			_ = s.store.SetRetained(p.Topic, p)
			if s.clusterMesh != nil {
				_ = s.clusterMesh.BroadcastRetained(p, false)
			}
		}
	}

	// Forward to streaming pipeline (Kafka / TSDB)
	if s.pipeline != nil {
		s.pipeline.IngestDirect(ctx.ClientID, p.Topic, p.Payload, p.QoS)
	}

	// Forward to cluster mesh
	if s.clusterRouter != nil {
		_ = s.clusterRouter.RoutePublishToCluster(p)
	}

	// Dispatch to local subscribers
	s.dispatchPublish(p, ctx.ClientID)

	return gnet.None
}

func (s *Server) storeSubscriberOffline(subClientID string, p *protocol.PublishPacket, grantedQoS byte, fwdProps *protocol.Properties) {
	if s.store == nil || grantedQoS == protocol.QoS0 {
		return
	}
	sess, ok := s.sessionMgr.Get(subClientID)
	if !ok || sess == nil || sess.CleanSession {
		return
	}
	offlineMsg := &protocol.PublishPacket{
		ProtocolLevel: p.ProtocolLevel,
		Topic:         p.Topic,
		Payload:       p.Payload,
		QoS:           grantedQoS,
		Retain:        false,
		Properties:    fwdProps,
	}
	_ = s.store.StoreOffline(subClientID, offlineMsg)
}

func (s *Server) dispatchPublish(p *protocol.PublishPacket, senderClientID string) {
	s.notifyInternalSubscribers(p.Topic, p.Payload)

	subscribers := s.router.MatchWithFilter(p.Topic, s.isClientOnline)
	if len(subscribers) == 0 {
		return
	}

	now := time.Now()
	expTime := expiryTimeFromProps(p.Properties, now)
	hasHooks := s.hookMgr != nil && s.hookMgr.HasDeliveredHooks()

	var qos0BytesV3 [2][]byte
	var qos0V3Encoded [2]bool
	var qos0BytesV5 [2][]byte
	var qos0V5Encoded [2]bool

	for _, sub := range subscribers {
		// MQTT 5.0 NoLocal: sender should not receive own message
		if sub.NoLocal && sub.ClientID == senderClientID {
			continue
		}

		// Grant QoS is min(publishQoS, subscribeQoS)
		grantedQoS := p.QoS
		if sub.QoS < grantedQoS {
			grantedQoS = sub.QoS
		}

		fwdProps := p.Properties.CloneForForward()
		if len(sub.MatchedSubIDs) > 0 {
			if fwdProps == nil {
				fwdProps = &protocol.Properties{}
			}
			fwdProps.SubscriptionIdentifiers = append([]int(nil), sub.MatchedSubIDs...)
		}

		entryVal, ok := s.conns.Load(sub.ClientID)
		if !ok {
			s.storeSubscriberOffline(sub.ClientID, p, grantedQoS, fwdProps)
			continue
		}
		entry, ok := entryVal.(*clientEntry)
		if !ok || entry == nil {
			s.storeSubscriberOffline(sub.ClientID, p, grantedQoS, fwdProps)
			continue
		}

		retainFlag := sub.RetainAsPublished && p.Retain

		clientProto := protocol.V311
		if entry.ctx != nil && entry.ctx.ProtocolLevel != 0 {
			clientProto = entry.ctx.ProtocolLevel
		}

		outPub := &protocol.PublishPacket{
			ProtocolLevel: clientProto,
			Topic:         p.Topic,
			Payload:       p.Payload,
			QoS:           grantedQoS,
			Retain:        retainFlag,
			Properties:    fwdProps,
		}

		if grantedQoS == protocol.QoS0 {
			var wireBytes []byte
			if len(sub.MatchedSubIDs) > 0 && clientProto == protocol.V50 {
				wireBytes, _ = outPub.Encode()
			} else {
				rIdx := 0
				if retainFlag {
					rIdx = 1
				}
				if clientProto == protocol.V50 {
					if !qos0V5Encoded[rIdx] {
						outPub.PacketID = 0
						qos0BytesV5[rIdx], _ = outPub.Encode()
						qos0V5Encoded[rIdx] = true
					}
					wireBytes = qos0BytesV5[rIdx]
				} else {
					if !qos0V3Encoded[rIdx] {
						outPub.PacketID = 0
						qos0BytesV3[rIdx], _ = outPub.Encode()
						qos0V3Encoded[rIdx] = true
					}
					wireBytes = qos0BytesV3[rIdx]
				}
			}
			if len(wireBytes) == 0 {
				continue
			}
			if entry.ctx != nil && entry.ctx.MaxPacketSize > 0 && uint32(len(wireBytes)) > entry.ctx.MaxPacketSize {
				continue
			}
			_, _ = entry.conn.Write(wireBytes)
			s.metrics.IncMsgSent(0)
			s.metrics.AddBytesSent(len(p.Payload))
			if hasHooks {
				var remoteAddr string
				if entry.conn != nil && entry.conn.RemoteAddr() != nil {
					remoteAddr = entry.conn.RemoteAddr().String()
				}
				hookCtx := hook.NewClientContext(sub.ClientID, "", remoteAddr)
				s.hookMgr.FireDelivered(hookCtx, outPub)
			}
		} else {
			// Check MaxPacketSize BEFORE allocating PacketID
			outPub.PacketID = 1
			encProbe, err := outPub.Encode()
			if err != nil {
				continue
			}
			if entry.ctx != nil && entry.ctx.MaxPacketSize > 0 && uint32(len(encProbe)) > entry.ctx.MaxPacketSize {
				continue
			}

			if sess, ok := s.sessionMgr.Get(sub.ClientID); ok && sess != nil {
				if entry.ctx != nil {
					if rm := entry.ctx.GetClientReceiveMax(); rm > 0 && sess.Inflight.Len() >= int(rm) {
						if !sess.CleanSession {
							s.storeSubscriberOffline(sub.ClientID, p, grantedQoS, fwdProps)
							entry.ctx.hasOfflineOverflow.Store(true)
						}
						continue
					}
				}
				if pid, err := sess.PacketIDs.Allocate(); err == nil {
					outPub.PacketID = pid
					_ = sess.Inflight.Push(&session.InflightMessage{
						PacketID:   pid,
						Packet:     outPub,
						Timestamp:  now,
						ExpiryTime: expTime,
					})
				} else {
					if !sess.CleanSession {
						s.storeSubscriberOffline(sub.ClientID, p, grantedQoS, fwdProps)
						if entry.ctx != nil {
							entry.ctx.hasOfflineOverflow.Store(true)
						}
					}
					continue
				}
			}
			encoded, err := outPub.Encode()
			if err == nil {
				_, _ = entry.conn.Write(encoded)
				s.metrics.IncMsgSent(grantedQoS)
				s.metrics.AddBytesSent(len(p.Payload))
				if hasHooks {
					var remoteAddr string
					if entry.conn != nil && entry.conn.RemoteAddr() != nil {
						remoteAddr = entry.conn.RemoteAddr().String()
					}
					hookCtx := hook.NewClientContext(sub.ClientID, "", remoteAddr)
					s.hookMgr.FireDelivered(hookCtx, outPub)
				}
			}
		}
	}
}

func (s *Server) handlePubrec(c ClientConn, ctx *ConnContext, p *protocol.PubrecPacket) gnet.Action {
	if ctx.ProtocolLevel == protocol.V50 && p.ReasonCode >= 0x80 {
		if ctx.Session != nil {
			if ctx.Session.Inflight != nil {
				ctx.Session.Inflight.Ack(p.PacketID)
			}
			ctx.Session.PacketIDs.Release(p.PacketID)
		}
		s.flushPendingOffline(ctx)
		return gnet.None
	}
	if ctx.Session != nil && ctx.Session.Inflight != nil {
		ctx.Session.Inflight.MarkPubrel(p.PacketID)
	}
	pubrel := &protocol.PubrelPacket{
		PacketID:   p.PacketID,
		ReasonCode: protocol.ReasonSuccess,
	}
	data, _ := pubrel.Encode()
	_, _ = c.Write(data)
	return gnet.None
}

func (s *Server) handlePubrel(c ClientConn, ctx *ConnContext, p *protocol.PubrelPacket) gnet.Action {
	var storedPub *protocol.PublishPacket
	var found bool
	if ctx.Session != nil {
		storedPub, found = ctx.Session.ReleaseQoS2Incoming(p.PacketID)
	}

	if !found || storedPub == nil {
		reason := protocol.ReasonSuccess
		if ctx.ProtocolLevel == protocol.V50 {
			reason = protocol.ReasonPacketIdentifierNotFound
		}
		pubcomp := &protocol.PubcompPacket{
			PacketID:   p.PacketID,
			ReasonCode: reason,
		}
		data, _ := pubcomp.Encode()
		_, _ = c.Write(data)
		return gnet.None
	}

	ctx.UntrackInboundQoS2(p.PacketID)

	pubcomp := &protocol.PubcompPacket{
		PacketID:   p.PacketID,
		ReasonCode: protocol.ReasonSuccess,
	}
	data, _ := pubcomp.Encode()
	_, _ = c.Write(data)

	// Release QoS 2 message and dispatch to local subscribers, pipeline, and cluster
	if storedPub.Retain {
		if len(storedPub.Payload) == 0 {
			_ = s.store.DeleteRetained(storedPub.Topic)
			if s.clusterMesh != nil {
				_ = s.clusterMesh.BroadcastRetained(storedPub, true)
			}
		} else {
			_ = s.store.SetRetained(storedPub.Topic, storedPub)
			if s.clusterMesh != nil {
				_ = s.clusterMesh.BroadcastRetained(storedPub, false)
			}
		}
	}
	if s.pipeline != nil {
		s.pipeline.IngestDirect(ctx.ClientID, storedPub.Topic, storedPub.Payload, storedPub.QoS)
	}
	if s.clusterRouter != nil {
		_ = s.clusterRouter.RoutePublishToCluster(storedPub)
	}
	s.dispatchPublish(storedPub, ctx.ClientID)
	return gnet.None
}

func (s *Server) handlePubcomp(c ClientConn, ctx *ConnContext, p *protocol.PubcompPacket) gnet.Action {
	if ctx.Session != nil {
		ctx.Session.Inflight.Ack(p.PacketID)
		ctx.Session.PacketIDs.Release(p.PacketID)
	}
	s.flushPendingOffline(ctx)
	return gnet.None
}

func (s *Server) handleAuth(c ClientConn, ctx *ConnContext, p *protocol.AuthPacket) gnet.Action {
	if ctx.ProtocolLevel != protocol.V50 || ctx.GetAuthMethod() == "" {
		return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
	}
	if s.hookMgr != nil && s.hookMgr.HasAuthHooks() {
		hookCtx := hook.NewClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String())
		resp, done, err := s.hookMgr.FireAuth(hookCtx, p)
		if err != nil {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonNotAuthorized)
		}
		if resp != nil {
			if data, encErr := resp.Encode(); encErr == nil {
				_, _ = c.Write(data)
			}
		}
		if !done {
			return gnet.None
		}
		return gnet.None
	}
	authResp := &protocol.AuthPacket{
		ReasonCode: protocol.ReasonSuccess,
	}
	data, _ := authResp.Encode()
	_, _ = c.Write(data)
	return gnet.None
}

func (s *Server) handleDisconnect(c ClientConn, ctx *ConnContext, p *protocol.DisconnectPacket) gnet.Action {
	if p.ReasonCode != protocol.ReasonDisconnectWithWill {
		ctx.CleanDisconnect = true
	}
	if ctx.ProtocolLevel == protocol.V50 && p.Properties != nil && p.Properties.SessionExpiryInterval != nil {
		if ctx.InitialSessionExpiry == 0 && *p.Properties.SessionExpiryInterval > 0 {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
		}
		ctx.SessionExpirySeconds = *p.Properties.SessionExpiryInterval
	}
	return gnet.Close
}

func (s *Server) handleSubscribe(c ClientConn, ctx *ConnContext, p *protocol.SubscribePacket) gnet.Action {
	retCodes := make([]byte, len(p.Topics))
	allRetained, _ := s.store.GetAllRetained()
	var retainedToSend []*protocol.PublishPacket

	var subID int
	if ctx.ProtocolLevel == protocol.V50 && p.Properties != nil && p.Properties.SubscriptionIdentifier != nil {
		subID = *p.Properties.SubscriptionIdentifier
	}

	subbedPersistent := false

	for i, sub := range p.Topics {
		if s.hookMgr != nil && s.hookMgr.HasAuthorizeHooks() {
			hookCtx := hook.NewClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String())
			allowed, err := s.hookMgr.FireAuthorize(hookCtx, hook.AuthActionSubscribe, sub.Topic)
			if err != nil || !allowed {
				if ctx.ProtocolLevel == protocol.V50 {
					retCodes[i] = protocol.ReasonNotAuthorized
				} else {
					retCodes[i] = 0x80
				}
				continue
			}
		}

		isNewSub := true
		opt := trie.SubOption{
			NoLocal:           sub.NoLocal,
			RetainAsPublished: sub.RetainAsPublished,
			RetainHandling:    sub.RetainHandling,
			SubscriptionID:    subID,
		}
		if ctx.Session != nil {
			subs := ctx.Session.GetSubscriptions()
			if _, exists := subs[sub.Topic]; exists {
				isNewSub = false
			}
			ctx.Session.AddSubscriptionOpt(sub.Topic, sub.QoS, opt)
			if !ctx.Session.CleanSession {
				subbedPersistent = true
			}
		}

		s.router.Subscribe(sub.Topic, ctx.ClientID, sub.QoS, opt)

		if s.clusterMesh != nil {
			_ = s.clusterMesh.BroadcastRoute("", sub.Topic, 1)
		}

		if ctx.ProtocolLevel == protocol.V50 {
			switch sub.QoS {
			case protocol.QoS0:
				retCodes[i] = protocol.ReasonGrantedQoS0
			case protocol.QoS1:
				retCodes[i] = protocol.ReasonGrantedQoS1
			case protocol.QoS2:
				retCodes[i] = protocol.ReasonGrantedQoS2
			default:
				retCodes[i] = protocol.ReasonUnspecifiedError
			}
		} else {
			retCodes[i] = sub.QoS
		}

		// Retain Handling (MQTT-4.8.2-6: Shared subscriptions MUST NOT receive retained messages on subscribe)
		_, _, isShared := trie.ParseSharedTopic(sub.Topic)
		shouldSendRetained := false
		if !isShared {
			if ctx.ProtocolLevel == protocol.V50 {
				if sub.RetainHandling == 0 || (sub.RetainHandling == 1 && isNewSub) {
					shouldSendRetained = true
				}
			} else {
				shouldSendRetained = true
			}
		}

		if shouldSendRetained && len(allRetained) > 0 {
			for _, rMsg := range allRetained {
				if trie.TopicFilterMatches(sub.Topic, rMsg.Topic) {
					if s.hookMgr != nil && s.hookMgr.HasAuthorizeHooks() {
						hookCtx := hook.NewClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String())
						allowed, err := s.hookMgr.FireAuthorize(hookCtx, hook.AuthActionSubscribe, rMsg.Topic)
						if err != nil || !allowed {
							continue
						}
					}
					rProps := rMsg.Properties.CloneForForward()
					if subID > 0 && ctx.ProtocolLevel == protocol.V50 {
						if rProps == nil {
							rProps = &protocol.Properties{}
						}
						rProps.SubscriptionIdentifiers = []int{subID}
					}
					if s.hookMgr != nil && s.hookMgr.HasPublishHooks() {
						hookCtx := hook.NewClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String())
						rPub := &protocol.PublishPacket{
							ProtocolLevel: ctx.ProtocolLevel,
							Topic:         rMsg.Topic,
							Payload:       rMsg.Payload,
							QoS:           rMsg.QoS,
							Retain:        true,
							Properties:    rProps,
						}
						drop, err := s.hookMgr.FirePublish(hookCtx, rPub)
						if err != nil || drop {
							continue
						}
					}
					grantedQoS := rMsg.QoS
					if sub.QoS < grantedQoS {
						grantedQoS = sub.QoS
					}
					outPub := &protocol.PublishPacket{
						ProtocolLevel: ctx.ProtocolLevel,
						Topic:         rMsg.Topic,
						Payload:       rMsg.Payload,
						QoS:           grantedQoS,
						Retain:        true,
						Properties:    rProps,
					}
					retainedToSend = append(retainedToSend, outPub)
				}
			}
		}
	}

	if subbedPersistent && ctx.Session != nil {
		s.persistSession(ctx.Session)
	}

	suback := &protocol.SubackPacket{
		ProtocolLevel: ctx.ProtocolLevel,
		PacketID:      p.PacketID,
		ReturnCodes:   retCodes,
	}
	data, _ := suback.Encode()
	_, _ = c.Write(data)

	// Deliver retained messages after SUBACK
	now := time.Now()
	for _, outPub := range retainedToSend {
		if outPub.QoS > protocol.QoS0 && ctx.Session != nil {
			outPub.PacketID = 1
			encProbe, err := outPub.Encode()
			if err != nil {
				continue
			}
			if ctx.MaxPacketSize > 0 && uint32(len(encProbe)) > ctx.MaxPacketSize {
				continue
			}
			pid, err := ctx.Session.PacketIDs.Allocate()
			if err != nil {
				continue
			}
			outPub.PacketID = pid
			_ = ctx.Session.Inflight.Push(&session.InflightMessage{
				PacketID:   pid,
				Packet:     outPub,
				Timestamp:  now,
				ExpiryTime: expiryTimeFromProps(outPub.Properties, now),
			})
		}
		if enc, err := outPub.Encode(); err == nil {
			if ctx.MaxPacketSize > 0 && uint32(len(enc)) > ctx.MaxPacketSize {
				continue
			}
			_, _ = c.Write(enc)
			if s.hookMgr != nil {
				hookCtx := hook.NewClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String())
				s.hookMgr.FireDelivered(hookCtx, outPub)
			}
		}
	}

	return gnet.None
}

func (s *Server) handleUnsubscribe(c ClientConn, ctx *ConnContext, p *protocol.UnsubscribePacket) gnet.Action {
	reasonCodes := make([]byte, len(p.Topics))
	var existingSubs map[string]byte
	if ctx.Session != nil {
		existingSubs = ctx.Session.GetSubscriptions()
	}
	changed := false

	for i, topic := range p.Topics {
		existed := true
		if existingSubs != nil {
			_, existed = existingSubs[topic]
		}
		if existed {
			reasonCodes[i] = protocol.ReasonSuccess
			changed = true
		} else if ctx.ProtocolLevel == protocol.V50 {
			reasonCodes[i] = protocol.ReasonNoSubscriptionExisted
		} else {
			reasonCodes[i] = protocol.ReasonSuccess
		}

		s.router.Unsubscribe(topic, ctx.ClientID)
		if ctx.Session != nil {
			ctx.Session.RemoveSubscription(topic)
		}
		if s.clusterMesh != nil && existed {
			_ = s.clusterMesh.BroadcastRoute("", topic, 2)
		}
	}

	if changed && ctx.Session != nil && !ctx.Session.CleanSession {
		s.persistSession(ctx.Session)
	}

	unsuback := &protocol.UnsubackPacket{
		ProtocolLevel: ctx.ProtocolLevel,
		PacketID:      p.PacketID,
		ReasonCodes:   reasonCodes,
	}
	data, _ := unsuback.Encode()
	_, _ = c.Write(data)

	return gnet.None
}

// SetClusterMesh connects a cluster mesh transport to this broker.
func (s *Server) SetClusterMesh(mesh *cluster.ClusterMesh) {
	if mesh == nil {
		return
	}
	s.clusterMesh = mesh
	s.clusterRouter = mesh.Router()
	mesh.SetMetrics(s.metrics)
}

// DeliverFromCluster dispatches an incoming cross-node cluster message to local subscribers.
func (s *Server) DeliverFromCluster(topic string, qos byte, payload []byte) {
	outPub := &protocol.PublishPacket{
		Topic:   topic,
		Payload: payload,
		QoS:     qos,
		Retain:  false,
	}
	s.dispatchPublish(outPub, "")
}

// DeliverPacketFromCluster dispatches a full PublishPacket received from cluster mesh (preserving properties).
func (s *Server) DeliverPacketFromCluster(pkt *protocol.PublishPacket) {
	if pkt == nil {
		return
	}
	outPub := &protocol.PublishPacket{
		ProtocolLevel: pkt.ProtocolLevel,
		Topic:         pkt.Topic,
		Payload:       pkt.Payload,
		QoS:           pkt.QoS,
		Retain:        false,
		Properties:    pkt.Properties.CloneForForward(),
	}
	s.dispatchPublish(outPub, "")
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
}

func (s *Server) handlePuback(c ClientConn, ctx *ConnContext, p *protocol.PubackPacket) gnet.Action {
	if ctx.Session != nil {
		ctx.Session.Inflight.Ack(p.PacketID)
		ctx.Session.PacketIDs.Release(p.PacketID)
	}
	s.flushPendingOffline(ctx)
	return gnet.None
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
	// Pipeline legacy streaming spooler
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
func (s *Server) ProcessPacket(conn ClientConn, ctx *ConnContext, pkt protocol.Packet) gnet.Action {
	return s.handlePacket(conn, ctx, pkt)
}

// OnConnClosed implements PacketDispatcher, notifying the core engine to release client state.
func (s *Server) OnConnClosed(ctx *ConnContext, remoteAddr string, err error) {
	s.closeClient(ctx, remoteAddr, err)
}

// RegisterListener registers an external network transport listener into the manager.
func (s *Server) RegisterListener(l TransportListener) {
	s.listeners.Register(l)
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
	return ql, nil
}

// QUICListener returns the active QUIC listener, if running.
func (s *Server) QUICListener() *QUICListener {
	return s.quicListener
}

// InternalSubscription represents an in-process topic subscriber.
type InternalSubscription struct {
	ID      string
	Filter  string
	Handler func(topic string, payload []byte)
}

// SubscribeInternal registers an in-process topic subscriber.
// Filter supports exact topics or MQTT wildcards (+, #).
func (s *Server) SubscribeInternal(filter string, handler func(topic string, payload []byte)) (string, func(), error) {
	if filter == "" {
		return "", nil, fmt.Errorf("filter cannot be empty")
	}
	if handler == nil {
		return "", nil, fmt.Errorf("handler cannot be nil")
	}

	id := fmt.Sprintf("sub_%d", s.internalSubSeq.Add(1))
	sub := &InternalSubscription{
		ID:      id,
		Filter:  filter,
		Handler: handler,
	}
	s.internalSubs.Store(id, sub)
	s.hasInternalSubs.Store(true)

	unsub := func() {
		_ = s.UnsubscribeInternal(id)
	}
	return id, unsub, nil
}

// UnsubscribeInternal unregisters an in-process topic subscriber by its ID.
func (s *Server) UnsubscribeInternal(id string) error {
	s.internalSubs.Delete(id)
	remaining := false
	s.internalSubs.Range(func(_, _ any) bool {
		remaining = true
		return false
	})
	s.hasInternalSubs.Store(remaining)
	return nil
}

func (s *Server) notifyInternalSubscribers(topic string, payload []byte) {
	if !s.hasInternalSubs.Load() {
		return
	}
	s.internalSubs.Range(func(key, value any) bool {
		sub, ok := value.(*InternalSubscription)
		if !ok {
			return true
		}
		if sub.Filter == "#" || sub.Filter == topic || pipeline.MatchTopicFilter(sub.Filter, topic) {
			func() {
				defer func() {
					if r := recover(); r != nil {
						log.Printf("[InternalSub] handler %s panicked: %v", sub.ID, r)
					}
				}()
				sub.Handler(topic, payload)
			}()
		}
		return true
	})
}
