package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/panjf2000/gnet/v2"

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
	Addr                  string // e.g. "tcp://0.0.0.0:1883"
	Multicore             bool
	ReusePort             bool
	TCPKeepAlive          time.Duration
	HandshakeTimeout      time.Duration // Max duration to wait for CONNECT packet (defaults to 10s)
	MaxPacketSize         uint32        // Max inbound MQTT packet size post-auth (defaults to 4MB)
	MaxConnections        int           // Max concurrent connections across all transports (0 = unlimited)
	MaxSubscriptions      int           // Max active subscriptions per session (0 = unlimited)
	MaxTopicLevels        int           // Max topic hierarchy levels separated by '/' (0 = unlimited)
	WriteTimeout          time.Duration // Write deadline for TLS/WS connections (defaults to 5s)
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
	regularRouter   *trie.Router
	sharedMu        sync.RWMutex
	sharedRouters   map[string]*trie.Router
	hasSharedSubs   atomic.Bool
	sessionMgr      *session.SessionManager
	store           store.MessageStore
	hookMgr         *hook.Manager
	clusterMesh     *cluster.ClusterMesh
	clusterRouter   *cluster.ClusterRouter
	pipeline        *pipeline.Pipeline
	pipelineRouter  *pipeline.Router
	conns           sync.Map // clientID -> *clientEntry
	unauthedConns   sync.Map // gnet.Conn -> *ConnContext (Slowloris pre-auth timeout defense)
	pendingWills    sync.Map // clientID -> *willTimerEntry
	persistedSessIDs sync.Map // clientID -> struct{}
	clientLocks     [64]sync.Mutex
	sessionGen      atomic.Uint64
	shuttingDown    atomic.Bool
	ready           atomic.Bool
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
	offlineMu       sync.Mutex
	offlineCounts   map[string]int64
	inflightCount   atomic.Int64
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
		regularRouter:  trie.NewRouter(nil),
		sharedRouters:  make(map[string]*trie.Router),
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
			hookCtx.Attrs["cert_cn"] = cn
		}
		if len(sans) > 0 {
			hookCtx.Attrs["cert_sans"] = append([]string(nil), sans...)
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
			r = trie.NewRouter(nil)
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
		s.sharedMu.RLock()
		r := s.sharedRouters[group]
		s.sharedMu.RUnlock()
		if r != nil {
			r.Unsubscribe(topic, clientID)
		}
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
	var inUse map[uint16]struct{}
	for i := 0; i < 65535; i++ {
		pid, err := sess.PacketIDs.Allocate()
		if err != nil {
			return 0, err
		}
		if sess.Inflight == nil || sess.Inflight.Len() == 0 {
			return pid, nil
		}
		if inUse == nil {
			pending := sess.Inflight.GetPending()
			inUse = make(map[uint16]struct{}, len(pending))
			for _, m := range pending {
				if m != nil {
					inUse[m.PacketID] = struct{}{}
				}
			}
		}
		if _, busy := inUse[pid]; !busy {
			return pid, nil
		}
	}
	return 0, session.ErrNoAvailablePacketID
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
			s.subscribeLocalRouter(topic, ps.ClientID, psub.QoS, opt)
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
		if len(ps.QoS2Inflight) > 0 {
			sess.RestoreQoS2Inflight(ps.QoS2Inflight)
		}
		s.sessionMgr.RestoreSession(sess)
		s.persistedSessIDs.Store(ps.ClientID, struct{}{})
	}
}

func (s *Server) persistSession(sess *session.Session) {
	if s.store == nil || sess == nil || sess.ClientID == "" {
		return
	}
	now := time.Now()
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
	s.persistedSessIDs.Store(sess.ClientID, struct{}{})
	_ = s.store.SaveSession(ps)
}

func (s *Server) cleanupExpiredSessionState(clientID string, subs map[string]byte) {
	s.persistedSessIDs.Delete(clientID)
	for topic := range subs {
		s.unsubscribeLocalRouter(topic, clientID)
		if s.clusterMesh != nil {
			_ = s.clusterMesh.BroadcastRoute("", topic, 2)
		}
	}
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

// OnBoot captures the gnet engine instance.
func (s *Server) OnBoot(eng gnet.Engine) (action gnet.Action) {
	s.eng = eng
	s.ready.Store(true)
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

	s.conns.Range(func(_, value any) bool {
		entry, ok := value.(*clientEntry)
		if !ok || entry == nil || entry.ctx == nil {
			return true
		}
		if entry.ctx.GetProtocolLevel() == protocol.V50 && entry.conn != nil && len(discV5Bytes) > 0 {
			entry.ctx.SetCleanDisconnect(true)
			_, _ = entry.conn.Write(discV5Bytes)
		}
		sess := entry.ctx.Session
		if sess != nil {
			willPersist := (entry.ctx.GetProtocolLevel() == protocol.V311 && !sess.CleanSession) ||
				(entry.ctx.GetProtocolLevel() == protocol.V50 && entry.ctx.SessionExpirySeconds > 0)
			if willPersist {
				expiry := entry.ctx.SessionExpirySeconds
				if entry.ctx.GetProtocolLevel() == protocol.V311 {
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
		if sess, exists := s.sessionMgr.Get(cid); exists && sess != nil && !sess.CleanSession {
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

			// 2. KeepAlive eviction and periodic QoS 1/2 inflight retransmission
			s.conns.Range(func(key, value any) bool {
				entry, ok := value.(*clientEntry)
				if !ok || entry == nil || entry.ctx == nil {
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
					due := sess.Inflight.DueForRetransmit(now, retryInterval)
					for _, inf := range due {
						if inf == nil {
							continue
						}
						if !inf.ExpiryTime.IsZero() && now.After(inf.ExpiryTime) {
							if _, acked := s.ackInflight(sess, inf.PacketID); acked {
								sess.PacketIDs.Release(inf.PacketID)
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
							pktCopy.ProtocolLevel = entry.ctx.GetProtocolLevel()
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
									}
									continue
								}
								_, _ = entry.conn.Write(enc)
							}
						}
					}
				}
				return true
			})

			// 3. Garbage collect expired MQTT sessions
			expiredSessions := s.sessionMgr.CleanExpiredSessions(now)
			for _, sess := range expiredSessions {
				if sess.Inflight != nil {
					if cnt := sess.Inflight.Len(); cnt > 0 {
						s.inflightCount.Add(-int64(cnt))
					}
				}
				s.cleanupExpiredSessionState(sess.ClientID, sess.GetSubscriptions())
			}
			s.metrics.SetInflightCount(s.inflightCount.Load())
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
	if !s.allowNewConn() {
		s.metrics.IncRateLimitDropped("conn")
		s.metrics.IncConnect("rejected")
		return nil, gnet.Close
	}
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
		s.updateRetainedMetric()
	}
	if s.pipeline != nil {
		s.pipeline.IngestDirect(senderID, willPub.Topic, willPub.Payload, willPub.QoS)
	}
	var localSharedGroups map[string]bool
	var hasShared bool
	if s.clusterRouter != nil {
		localSharedGroups, hasShared = s.clusterRouter.RoutePublishToClusterScoped(willPub)
	}
	s.dispatchPublishScoped(willPub, senderID, false, hasShared, localSharedGroups)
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

	cleanDisc := ctx.IsCleanDisconnect()
	if cleanDisc {
		s.metrics.IncDisconnect("clean")
	} else if err != nil && strings.Contains(strings.ToLower(err.Error()), "timeout") {
		s.metrics.IncDisconnect("timeout")
	} else {
		s.metrics.IncDisconnect("error")
	}

	hookCtx := s.newHookClientContext(ctx.ClientID, ctx.Username, remoteAddr, ctx)

	mu := s.clientLock(ctx.ClientID)
	mu.Lock()

	if ctx.evicted.Load() {
		mu.Unlock()
		s.hookMgr.FireDisconnect(hookCtx, err)
		return
	}

	// Verify this disconnect still belongs to the active session generation
	if ctx.Session != nil && ctx.SessionGen != 0 {
		curSess, sessExists := s.sessionMgr.Get(ctx.ClientID)
		if !sessExists || curSess != ctx.Session || curSess.GetGeneration() != ctx.SessionGen {
			mu.Unlock()
			s.hookMgr.FireDisconnect(hookCtx, err)
			return
		}
	}

	if s.pubLimiter != nil {
		s.pubLimiter.Remove(ctx.ClientID)
	}
	if ctx.entry != nil {
		s.conns.CompareAndDelete(ctx.ClientID, ctx.entry)
	} else {
		s.conns.Delete(ctx.ClientID)
	}

	// LWT (Last Will and Testament) execution on abnormal disconnect (suppressed during server shutdown)
	var immediateWill *protocol.PublishPacket
	if !s.shuttingDown.Load() && !cleanDisc && ctx.WillTopic != "" {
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

		protoLevel := ctx.GetProtocolLevel()
		if protoLevel == protocol.V50 && willDelay > 0 && ctx.SessionExpirySeconds > 0 {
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
			delayCopy := willDelay
			entry.timer = time.AfterFunc(time.Duration(delayCopy)*time.Second, func() {
				if entry.canceled.Load() {
					return
				}
				if cur, ok := s.pendingWills.Load(clientID); ok && cur == entry {
					s.pendingWills.Delete(clientID)
				}
				if willPub.Properties != nil && willPub.Properties.MessageExpiryInterval != nil {
					if *willPub.Properties.MessageExpiryInterval <= delayCopy {
						return
					}
					rem := *willPub.Properties.MessageExpiryInterval - delayCopy
					willPub.Properties.MessageExpiryInterval = &rem
				}
				s.publishWill(willPub, clientID)
			})
			s.pendingWills.Store(clientID, entry)
		} else {
			immediateWill = willPub
		}
	}

	// MQTT session lifecycle handling on disconnect guarded by generation token
	var expiredSubs map[string]byte
	var cleanupClientID string
	if ctx.Session != nil {
		protoLevel := ctx.GetProtocolLevel()
		willPersist := (protoLevel == protocol.V311 && !ctx.Session.CleanSession) ||
			(protoLevel == protocol.V50 && ctx.SessionExpirySeconds > 0)
		if willPersist {
			expiry := ctx.SessionExpirySeconds
			if protoLevel == protocol.V311 {
				expiry = 0xFFFFFFFF
			}
			if ctx.Session.SetDisconnectedIfGen(ctx.SessionGen) {
				ctx.Session.SetDisconnected(time.Now(), expiry)
				s.persistSession(ctx.Session)
			}
		} else {
			subs := ctx.Session.GetSubscriptions()
			infLen := 0
			if ctx.Session.Inflight != nil {
				infLen = ctx.Session.Inflight.Len()
			}
			if s.sessionMgr.DeleteIfGen(ctx.ClientID, ctx.SessionGen) {
				if infLen > 0 {
					s.metrics.SetInflightCount(s.inflightCount.Add(-int64(infLen)))
				}
				expiredSubs = subs
				cleanupClientID = ctx.ClientID
			}
		}
	}
	mu.Unlock()

	if cleanupClientID != "" {
		s.cleanupExpiredSessionState(cleanupClientID, expiredSubs)
	}
	s.hookMgr.FireDisconnect(hookCtx, err)
	if immediateWill != nil {
		s.publishWill(immediateWill, ctx.ClientID)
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
		if entry.ctx != nil {
			if p := entry.ctx.GetProtocolLevel(); p != 0 {
				subProto = p
			}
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
		if entry.ctx != nil {
			if maxSz := entry.ctx.GetMaxPacketSize(); maxSz > 0 && uint32(len(wireBytes)) > maxSz {
				continue
			}
		}
		_, _ = entry.conn.Write(wireBytes)
		s.metrics.IncMsgSent(0)
		s.metrics.AddBytesSent(len(wireBytes))
	}
}

// OnTraffic handles stream parsing and packet routing.
func (s *Server) OnTraffic(c gnet.Conn) (action gnet.Action) {
	ctx, ok := c.Context().(*ConnContext)
	if !ok || ctx == nil || ctx.closing.Load() {
		return gnet.Close
	}
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[Server] Recovered from panic in OnTraffic for client %s (%s): %v", ctx.ClientID, c.RemoteAddr(), r)
			action = gnet.Close
		}
	}()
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
		protoLevel := ctx.GetProtocolLevel()

		// Fast-Path: Safe direct wire forwarding for authenticated V3.1.1 QoS 0 PUBLISH
		if ctx.IsAuthed() && (buf[offset]>>4) == protocol.PUBLISH {
			flags := buf[offset] & 0x0F
			dup := (flags & 0x08) != 0
			qos := (flags >> 1) & 0x03
			retain := (flags & 0x01) != 0

			if !dup && qos == protocol.QoS0 && !retain &&
				!s.hookMgr.HasPublishHooks() && !s.hookMgr.HasAuthorizeHooks() && !s.hookMgr.HasDeliveredHooks() &&
				s.clusterRouter == nil && !s.hasSharedSubs.Load() && protoLevel != protocol.V50 {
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
								topicStr := pipeline.BytesToString(topicBytes)
								if !protocol.ValidatePublishTopic(topicStr) || s.exceedsMaxTopicLevels(topicStr) {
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
										if pipeMsg.Topic != ownedTopic || !bytes.Equal(pipeMsg.Payload, payloadBytes) {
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

		pkt, consumed, err := protocol.DecodePacketLimit(buf[offset:], maxIn, protoLevel)
		if err != nil {
			log.Printf("Packet decode error: %v, closing connection", err)
			if offset > 0 {
				_, _ = c.Discard(offset)
			}
			if errors.Is(err, protocol.ErrPacketTooLarge) && ctx.IsAuthed() && protoLevel == protocol.V50 {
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
	if ctx != nil && ctx.GetProtocolLevel() == protocol.V50 {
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
			if ctx.GetProtocolLevel() == protocol.V50 && ctx.GetAuthMethod() != "" {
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
	if ctx.IsAuthed() || ctx.GetPendingConnect() != nil {
		return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
	}

	ctx.SetProtocolLevel(p.ProtocolLevel)

	// Rate limiting on incoming connections
	if s.connLimiter != nil && !s.connLimiter.Allow(c.RemoteAddr().String()) {
		s.metrics.IncRateLimitDropped("conn")
		s.metrics.IncConnect("rejected")
		return gnet.Close
	}

	// Validate Will parameters if WillFlag is set
	if p.WillFlag {
		if p.WillQoS > protocol.QoS2 || !protocol.ValidatePublishTopic(p.WillTopic) || s.exceedsMaxTopicLevels(p.WillTopic) {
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
			ctx.SetMaxPacketSize(*p.Properties.MaximumPacketSize)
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

	hookCtx := s.newHookClientContext(p.ClientID, p.Username, c.RemoteAddr().String(), ctx)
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

	// MQTT 5.0 Pre-CONNACK Enhanced AUTH challenge-response when AuthHook is registered
	if p.ProtocolLevel == protocol.V50 && ctx.GetAuthMethod() != "" && s.hookMgr != nil && s.hookMgr.HasAuthHooks() {
		var authData []byte
		if p.Properties != nil && len(p.Properties.AuthenticationData) > 0 {
			authData = append([]byte(nil), p.Properties.AuthenticationData...)
		}
		initAuth := &protocol.AuthPacket{
			ReasonCode: protocol.ReasonContinueAuth,
			Properties: &protocol.Properties{
				AuthenticationMethod: ctx.GetAuthMethod(),
				AuthenticationData:   authData,
			},
		}
		resp, allow, authErr := s.hookMgr.FireAuth(hookCtx, initAuth)
		if authErr != nil || !allow {
			s.metrics.IncConnect("auth_failed")
			reason := protocol.ReasonNotAuthorized
			if resp != nil && resp.ReasonCode >= 0x80 {
				reason = resp.ReasonCode
			}
			connack := &protocol.ConnackPacket{
				ProtocolLevel: protocol.V50,
				ReasonCode:    reason,
			}
			data, _ := connack.Encode()
			return s.writeAndClose(c, ctx, data)
		}
		if resp != nil && resp.ReasonCode == protocol.ReasonContinueAuth {
			ctx.SetPendingConnect(p)
			if resp.Properties == nil {
				resp.Properties = &protocol.Properties{AuthenticationMethod: ctx.GetAuthMethod()}
			} else if resp.Properties.AuthenticationMethod == "" {
				resp.Properties.AuthenticationMethod = ctx.GetAuthMethod()
			}
			if data, encErr := resp.Encode(); encErr == nil {
				_, _ = c.Write(data)
			}
			return gnet.None
		}
		return s.completeConnect(c, ctx, p, resp)
	}

	return s.completeConnect(c, ctx, p, nil)
}

func (s *Server) completeConnect(c ClientConn, ctx *ConnContext, p *protocol.ConnectPacket, authResp *protocol.AuthPacket) gnet.Action {
	s.metrics.IncConnect("success")

	cleanStart := p.CleanStart
	if p.ProtocolLevel == protocol.V311 {
		cleanStart = p.CleanSession
	}
	willPersist := (p.ProtocolLevel == protocol.V311 && !p.CleanSession) ||
		(p.ProtocolLevel == protocol.V50 && ctx.SessionExpirySeconds > 0)

	var oldEntryToClose *clientEntry
	var staleSubs map[string]byte
	var staleCleanupID string

	mu := s.clientLock(p.ClientID)
	mu.Lock()

	// Cancel any pending delayed Will timer for this ClientID upon reconnect
	if val, loaded := s.pendingWills.LoadAndDelete(p.ClientID); loaded {
		if entry, ok := val.(*willTimerEntry); ok {
			entry.Cancel()
		}
	}

	// Clean old router/store state if cleanStart or old session already expired
	if oldSess, ok := s.sessionMgr.Get(p.ClientID); ok {
		if cleanStart || oldSess.IsExpired(time.Now()) {
			staleSubs = oldSess.GetSubscriptions()
			staleCleanupID = p.ClientID
			if oldSess.Inflight != nil {
				if cnt := oldSess.Inflight.Len(); cnt > 0 {
					s.metrics.SetInflightCount(s.inflightCount.Add(-int64(cnt)))
				}
			}
		}
	} else if cleanStart {
		staleCleanupID = p.ClientID
	}

	// Evict existing connection with duplicate ClientID safely under per-ClientID mutex
	if oldVal, ok := s.conns.Load(p.ClientID); ok {
		if oldEntry, ok := oldVal.(*clientEntry); ok && oldEntry != nil && oldEntry.ctx != nil {
			oldEntry.ctx.evicted.Store(true)
			oldEntry.ctx.closing.Store(true)
			oldEntryToClose = oldEntry
		}
	}

	sess, sessionPresent := s.sessionMgr.AcquireSession(p.ClientID, cleanStart, willPersist, ctx.SessionExpirySeconds)
	gen := s.sessionGen.Add(1)
	sess.SetGeneration(gen)

	ctx.SessionGen = gen
	ctx.ClientID = p.ClientID
	ctx.Username = p.Username
	ctx.SetKeepAlive(time.Duration(p.KeepAlive) * time.Second)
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
	mu.Unlock()

	if staleCleanupID != "" {
		s.cleanupExpiredSessionState(staleCleanupID, staleSubs)
	}
	if oldEntryToClose != nil {
		s.asyncEvictConn(oldEntryToClose)
	}
	if s.clusterMesh != nil {
		_ = s.clusterMesh.BroadcastClientKick(p.ClientID)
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
		if authResp != nil && authResp.Properties != nil && len(authResp.Properties.AuthenticationData) > 0 {
			props.AuthenticationData = append([]byte(nil), authResp.Properties.AuthenticationData...)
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
		rm := int(ctx.GetClientReceiveMax())
		maxOutSize := ctx.GetMaxPacketSize()
		protoLevel := ctx.GetProtocolLevel()
		sentPubCount := 0

		if sess.Inflight != nil {
			for _, inflight := range sess.Inflight.GetPending() {
				if inflight == nil {
					continue
				}
				if !inflight.ExpiryTime.IsZero() && now.After(inflight.ExpiryTime) {
					if _, acked := s.ackInflight(sess, inflight.PacketID); acked {
						sess.PacketIDs.Release(inflight.PacketID)
					}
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
					pktCopy.ProtocolLevel = protoLevel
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
					enc, err := pktCopy.Encode()
					if err != nil {
						if _, acked := s.ackInflight(sess, inflight.PacketID); acked {
							sess.PacketIDs.Release(inflight.PacketID)
						}
						continue
					}
					if maxOutSize > 0 && uint32(len(enc)) > maxOutSize {
						if _, acked := s.ackInflight(sess, inflight.PacketID); acked {
							sess.PacketIDs.Release(inflight.PacketID)
						}
						continue
					}
					if rm > 0 && sentPubCount >= rm {
						// Respect client ReceiveMaximum on reconnect by moving excess inflight back to queue
						if _, acked := s.ackInflight(sess, inflight.PacketID); acked {
							sess.PacketIDs.Release(inflight.PacketID)
						}
						pktCopy.Dup = false
						pktCopy.PacketID = 0
						if !sess.CleanSession && s.store != nil {
							_ = s.store.StoreOffline(p.ClientID, &pktCopy)
							s.recordOfflineAdd(p.ClientID, 1)
						} else {
							sess.EnqueuePending(&pktCopy)
						}
						ctx.hasOfflineOverflow.Store(true)
						continue
					}
					inflight.Retries++
					sentPubCount++
					_, _ = c.Write(enc)
				}
			}
		}

		s.deliverOfflineForSession(entry, sess)
	} else if s.store != nil {
		_ = s.store.ClearOffline(p.ClientID)
		s.recordOfflineClear(p.ClientID)
		if !willPersist {
			_ = s.store.DeleteSession(p.ClientID)
		}
	}

	return gnet.None
}

func (s *Server) deliverOfflineForSession(entry *clientEntry, sess *session.Session) {
	if s.store == nil || entry == nil || entry.ctx == nil || sess == nil {
		return
	}
	clientID := entry.ctx.ClientID
	rm := int(entry.ctx.GetClientReceiveMax())

	if batchStore, ok := s.store.(store.OfflineBatchStore); ok {
		for {
			avail := 1024
			if sess.Inflight != nil {
				avail = 1024 - sess.Inflight.Len()
			}
			if rm > 0 {
				rmAvail := rm
				if sess.Inflight != nil {
					rmAvail = rm - sess.Inflight.Len()
				}
				if rmAvail < avail {
					avail = rmAvail
				}
			}
			if avail <= 0 {
				entry.ctx.hasOfflineOverflow.Store(true)
				return
			}
			msgs, hasMore, err := batchStore.FetchOfflineBatch(clientID, avail)
			if err != nil {
				return
			}
			s.recordOfflinePop(clientID, len(msgs), hasMore)
			if hasMore {
				entry.ctx.hasOfflineOverflow.Store(true)
			}
			if len(msgs) > 0 {
				s.deliverOfflineSlice(entry, msgs)
			}
			if !hasMore || len(msgs) == 0 {
				return
			}
		}
	}

	offlineMsgs, err := s.store.FetchOffline(clientID)
	s.recordOfflineClear(clientID)
	if err == nil && len(offlineMsgs) > 0 {
		s.deliverOfflineSlice(entry, offlineMsgs)
	}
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
	maxOutSize := entry.ctx.GetMaxPacketSize()
	protoLevel := entry.ctx.GetProtocolLevel()
	now := time.Now()

	requeueRemaining := func(rem []*protocol.PublishPacket) {
		if len(rem) == 0 {
			return
		}
		if !sess.CleanSession && s.store != nil {
			for _, remMsg := range rem {
				_ = s.store.StoreOffline(entry.ctx.ClientID, remMsg)
				s.recordOfflineAdd(entry.ctx.ClientID, 1)
			}
		} else {
			for _, remMsg := range rem {
				sess.EnqueuePending(remMsg)
			}
		}
		entry.ctx.hasOfflineOverflow.Store(true)
	}

	for i, msg := range msgs {
		if msg == nil {
			continue
		}
		if rm > 0 && sess.Inflight.Len() >= int(rm) {
			requeueRemaining(msgs[i:])
			break
		}
		outPub := &protocol.PublishPacket{
			ProtocolLevel: protoLevel,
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
			if maxOutSize > 0 && uint32(len(encCheck)) > maxOutSize {
				continue
			}
			pid, err := allocatePacketID(sess)
			if err != nil {
				requeueRemaining(msgs[i:])
				break
			}
			outPub.PacketID = pid
			if err := s.pushInflight(sess, &session.InflightMessage{
				PacketID:   pid,
				Packet:     outPub,
				Timestamp:  now,
				ExpiryTime: expTime,
			}); err != nil {
				sess.PacketIDs.Release(pid)
				requeueRemaining(msgs[i:])
				break
			}
			if enc, err := outPub.Encode(); err == nil {
				_, _ = entry.conn.Write(enc)
				s.metrics.IncMsgSent(outPub.QoS)
				s.metrics.AddBytesSent(len(enc))
			}
		} else {
			if enc, err := outPub.Encode(); err == nil {
				if maxOutSize > 0 && uint32(len(enc)) > maxOutSize {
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
	if ctx == nil || ctx.ClientID == "" || ctx.Session == nil {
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

	sess := ctx.Session
	rm := int(ctx.GetClientReceiveMax())

	availSlots := func() int {
		avail := 1024
		if sess.Inflight != nil {
			avail = 1024 - sess.Inflight.Len()
		}
		if rm > 0 {
			rmAvail := rm
			if sess.Inflight != nil {
				rmAvail = rm - sess.Inflight.Len()
			}
			if rmAvail < avail {
				avail = rmAvail
			}
		}
		return avail
	}

	// 1. Drain bounded in-memory PendingOutbound (used by clean sessions / overflow)
	avail := availSlots()
	if avail > 0 {
		pending, hasMorePending := sess.DequeuePending(avail)
		if hasMorePending {
			ctx.hasOfflineOverflow.Store(true)
		}
		if len(pending) > 0 {
			s.deliverOfflineSlice(entry, pending)
		}
	} else {
		ctx.hasOfflineOverflow.Store(true)
		return
	}

	// 2. Drain persistent offline store using O(1) OfflineBatchStore when supported
	if s.store == nil || sess.CleanSession {
		return
	}
	avail = availSlots()
	if avail <= 0 {
		ctx.hasOfflineOverflow.Store(true)
		return
	}
	if batchStore, ok := s.store.(store.OfflineBatchStore); ok {
		msgs, hasMore, err := batchStore.FetchOfflineBatch(ctx.ClientID, avail)
		if err != nil {
			return
		}
		s.recordOfflinePop(ctx.ClientID, len(msgs), hasMore)
		if hasMore {
			ctx.hasOfflineOverflow.Store(true)
		}
		if len(msgs) > 0 {
			s.deliverOfflineSlice(entry, msgs)
		}
		return
	}

	msgs, err := s.store.FetchOffline(ctx.ClientID)
	s.recordOfflineClear(ctx.ClientID)
	if err != nil || len(msgs) == 0 {
		return
	}
	s.deliverOfflineSlice(entry, msgs)
}

func (s *Server) handlePublish(c ClientConn, ctx *ConnContext, p *protocol.PublishPacket) gnet.Action {
	protoLevel := ctx.GetProtocolLevel()

	// MQTT 5.0 [MQTT-3.3.4-6]: Client PUBLISH MUST NOT include Subscription Identifier
	if protoLevel == protocol.V50 && p.Properties != nil &&
		(p.Properties.SubscriptionIdentifier != nil || len(p.Properties.SubscriptionIdentifiers) > 0) {
		return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
	}

	// MQTT 5.0 Topic Alias resolution & validation
	if protoLevel == protocol.V50 && p.Properties != nil && p.Properties.TopicAlias != nil {
		alias := *p.Properties.TopicAlias
		if alias == 0 || alias > brokerTopicAliasMax {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonTopicAliasInvalid)
		}
		if p.Topic != "" {
			if !protocol.ValidatePublishTopic(p.Topic) || s.exceedsMaxTopicLevels(p.Topic) {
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

	// Topic validation: PUBLISH topic MUST NOT contain wildcards (+ or #), null bytes, be empty, or exceed MaxTopicLevels
	if !protocol.ValidatePublishTopic(p.Topic) || s.exceedsMaxTopicLevels(p.Topic) {
		log.Printf("Client %s sent invalid PUBLISH topic: %s", ctx.ClientID, p.Topic)
		if protoLevel == protocol.V50 {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonTopicNameInvalid)
		}
		return gnet.Close
	}

	// Rate limiting on incoming publish
	if s.pubLimiter != nil && !s.pubLimiter.Allow(ctx.ClientID) {
		s.metrics.IncRateLimitDropped("publish")
		if protoLevel == protocol.V50 {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonQuotaExceeded)
		}
		return gnet.None
	}

	s.metrics.IncMsgReceived(p.QoS)
	s.metrics.AddBytesReceived(len(p.Payload))

	if s.hookMgr != nil && s.hookMgr.HasAuthorizeHooks() {
		hookCtx := s.newHookClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String(), ctx)
		allow, err := s.hookMgr.FireAuthorize(hookCtx, hook.AuthActionPublish, p.Topic)
		if err != nil || !allow {
			if p.QoS == protocol.QoS1 && protoLevel == protocol.V50 {
				puback := &protocol.PubackPacket{
					PacketID:   p.PacketID,
					ReasonCode: protocol.ReasonNotAuthorized,
				}
				data, _ := puback.Encode()
				_, _ = c.Write(data)
			} else if p.QoS == protocol.QoS2 && protoLevel == protocol.V50 {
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
		hookCtx := s.newHookClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String(), ctx)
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
			if errors.Is(err, pipeline.ErrUnauthorized) {
				if p.QoS == protocol.QoS1 {
					puback := &protocol.PubackPacket{
						PacketID:   p.PacketID,
						ReasonCode: protocol.ReasonNotAuthorized,
					}
					data, _ := puback.Encode()
					_, _ = c.Write(data)
				} else if p.QoS == protocol.QoS2 && protoLevel == protocol.V50 {
					pubrec := &protocol.PubrecPacket{
						PacketID:   p.PacketID,
						ReasonCode: protocol.ReasonNotAuthorized,
					}
					data, _ := pubrec.Encode()
					_, _ = c.Write(data)
				}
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
		s.updateRetainedMetric()
	}

	// Forward to streaming pipeline (Kafka / TSDB)
	if s.pipeline != nil {
		s.pipeline.IngestDirect(ctx.ClientID, p.Topic, p.Payload, p.QoS)
	}

	// Forward to cluster mesh and coordinate shared subscriptions cluster-wide
	var localSharedGroups map[string]bool
	var hasShared bool
	if s.clusterRouter != nil {
		localSharedGroups, hasShared = s.clusterRouter.RoutePublishToClusterScoped(p)
	}

	// Dispatch to local subscribers
	s.dispatchPublishScoped(p, ctx.ClientID, false, hasShared, localSharedGroups)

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
	if err := s.store.StoreOffline(subClientID, offlineMsg); err == nil {
		s.recordOfflineAdd(subClientID, 1)
	}
}

func mergeMatchedSubscriber(dst, src trie.Subscriber) trie.Subscriber {
	if src.QoS > dst.QoS {
		dst.QoS = src.QoS
	}
	dst.RetainAsPublished = dst.RetainAsPublished || src.RetainAsPublished
	dst.NoLocal = dst.NoLocal && src.NoLocal
	if dst.SubscriptionID == 0 && src.SubscriptionID > 0 {
		dst.SubscriptionID = src.SubscriptionID
	}
	seen := make(map[int]struct{}, len(dst.MatchedSubIDs)+len(src.MatchedSubIDs))
	var ids []int
	addID := func(id int) {
		if id <= 0 {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	for _, id := range dst.MatchedSubIDs {
		addID(id)
	}
	if len(dst.MatchedSubIDs) == 0 && dst.SubscriptionID > 0 {
		addID(dst.SubscriptionID)
	}
	for _, id := range src.MatchedSubIDs {
		addID(id)
	}
	if len(src.MatchedSubIDs) == 0 && src.SubscriptionID > 0 {
		addID(src.SubscriptionID)
	}
	dst.MatchedSubIDs = ids
	return dst
}

func (s *Server) matchScopedSubscribers(topic string, scopedShared bool, allowedSharedGroups map[string]bool) []trie.Subscriber {
	if !scopedShared && !s.hasSharedSubs.Load() {
		return s.router.MatchWithFilter(topic, s.isClientOnline)
	}
	if !scopedShared && s.clusterMesh == nil {
		return s.router.MatchWithFilter(topic, s.isClientOnline)
	}

	regSubs := s.regularRouter.MatchWithFilter(topic, s.isClientOnline)
	if len(allowedSharedGroups) == 0 {
		return regSubs
	}

	merged := make(map[string]trie.Subscriber, len(regSubs)+len(allowedSharedGroups))
	for _, sub := range regSubs {
		merged[sub.ClientID] = sub
	}

	s.sharedMu.RLock()
	for grp := range allowedSharedGroups {
		gr := s.sharedRouters[grp]
		if gr == nil {
			continue
		}
		for _, sub := range gr.MatchWithFilter(topic, s.isClientOnline) {
			if prev, ok := merged[sub.ClientID]; ok {
				merged[sub.ClientID] = mergeMatchedSubscriber(prev, sub)
			} else {
				merged[sub.ClientID] = sub
			}
		}
	}
	s.sharedMu.RUnlock()

	if len(merged) == 0 {
		return nil
	}
	out := make([]trie.Subscriber, 0, len(merged))
	for _, sub := range merged {
		out = append(out, sub)
	}
	return out
}

func (s *Server) dispatchPublish(p *protocol.PublishPacket, senderClientID string) {
	s.dispatchPublishScoped(p, senderClientID, false, false, nil)
}

func (s *Server) dispatchPublishScoped(p *protocol.PublishPacket, senderClientID string, fromCluster bool, scopedShared bool, allowedSharedGroups map[string]bool) {
	s.notifyInternalSubscribers(p.Topic, p.Payload)

	var subscribers []trie.Subscriber
	if fromCluster {
		subscribers = s.matchScopedSubscribers(p.Topic, true, allowedSharedGroups)
	} else if scopedShared {
		subscribers = s.matchScopedSubscribers(p.Topic, true, allowedSharedGroups)
	} else {
		subscribers = s.router.MatchWithFilter(p.Topic, s.isClientOnline)
	}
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
		var maxOutSize uint32
		if entry.ctx != nil {
			if pLevel := entry.ctx.GetProtocolLevel(); pLevel != 0 {
				clientProto = pLevel
			}
			maxOutSize = entry.ctx.GetMaxPacketSize()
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
			if maxOutSize > 0 && uint32(len(wireBytes)) > maxOutSize {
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
				hookCtx := s.newHookClientContext(sub.ClientID, "", remoteAddr, entry.ctx)
				s.hookMgr.FireDelivered(hookCtx, outPub)
			}
		} else {
			// Check MaxPacketSize BEFORE allocating PacketID
			outPub.PacketID = 1
			encProbe, err := outPub.Encode()
			if err != nil {
				continue
			}
			if maxOutSize > 0 && uint32(len(encProbe)) > maxOutSize {
				continue
			}

			overflow := func(sess *session.Session) {
				if !sess.CleanSession {
					s.storeSubscriberOffline(sub.ClientID, p, grantedQoS, fwdProps)
				} else {
					outPub.PacketID = 0
					sess.EnqueuePending(outPub)
				}
				if entry.ctx != nil {
					entry.ctx.hasOfflineOverflow.Store(true)
				}
			}

			if sess, ok := s.sessionMgr.Get(sub.ClientID); ok && sess != nil {
				if entry.ctx != nil {
					if rm := entry.ctx.GetClientReceiveMax(); rm > 0 && sess.Inflight.Len() >= int(rm) {
						overflow(sess)
						continue
					}
				}
				pid, err := allocatePacketID(sess)
				if err != nil {
					overflow(sess)
					continue
				}
				outPub.PacketID = pid
				if err := s.pushInflight(sess, &session.InflightMessage{
					PacketID:   pid,
					Packet:     outPub,
					Timestamp:  now,
					ExpiryTime: expTime,
				}); err != nil {
					sess.PacketIDs.Release(pid)
					overflow(sess)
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
					hookCtx := s.newHookClientContext(sub.ClientID, "", remoteAddr, entry.ctx)
					s.hookMgr.FireDelivered(hookCtx, outPub)
				}
			}
		}
	}
}

func (s *Server) handlePubrec(c ClientConn, ctx *ConnContext, p *protocol.PubrecPacket) gnet.Action {
	if ctx.GetProtocolLevel() == protocol.V50 && p.ReasonCode >= 0x80 {
		if ctx.Session != nil {
			if _, ok := s.ackMatchingInflight(ctx.Session, p.PacketID, session.InflightPublish); ok {
				ctx.Session.PacketIDs.Release(p.PacketID)
			}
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

	if !found {
		reason := protocol.ReasonSuccess
		if ctx.GetProtocolLevel() == protocol.V50 {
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

	// Recovered QoS 2 packet ID (storedPub == nil): complete handshake without re-dispatching
	if storedPub == nil {
		return gnet.None
	}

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
		s.updateRetainedMetric()
	}
	if s.pipeline != nil {
		s.pipeline.IngestDirect(ctx.ClientID, storedPub.Topic, storedPub.Payload, storedPub.QoS)
	}
	var localSharedGroups map[string]bool
	var hasShared bool
	if s.clusterRouter != nil {
		localSharedGroups, hasShared = s.clusterRouter.RoutePublishToClusterScoped(storedPub)
	}
	s.dispatchPublishScoped(storedPub, ctx.ClientID, false, hasShared, localSharedGroups)
	return gnet.None
}

func (s *Server) handlePubcomp(c ClientConn, ctx *ConnContext, p *protocol.PubcompPacket) gnet.Action {
	if ctx.Session != nil {
		if _, ok := s.ackMatchingInflight(ctx.Session, p.PacketID, session.InflightPubrel); ok {
			ctx.Session.PacketIDs.Release(p.PacketID)
		}
	}
	s.flushPendingOffline(ctx)
	return gnet.None
}

func (s *Server) handleAuth(c ClientConn, ctx *ConnContext, p *protocol.AuthPacket) gnet.Action {
	authMethod := ctx.GetAuthMethod()
	if ctx.GetProtocolLevel() != protocol.V50 || authMethod == "" {
		return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
	}
	if p.Properties != nil && p.Properties.AuthenticationMethod != "" && p.Properties.AuthenticationMethod != authMethod {
		return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
	}
	if (p.Properties == nil || p.Properties.AuthenticationMethod == "") && p.ReasonCode != protocol.ReasonSuccess {
		return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
	}

	if !ctx.IsAuthed() {
		pending := ctx.GetPendingConnect()
		if pending == nil || s.hookMgr == nil || !s.hookMgr.HasAuthHooks() {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
		}
		hookCtx := s.newHookClientContext(pending.ClientID, pending.Username, c.RemoteAddr().String(), ctx)
		resp, allow, err := s.hookMgr.FireAuth(hookCtx, p)
		if err != nil || !allow {
			s.metrics.IncConnect("auth_failed")
			reason := protocol.ReasonNotAuthorized
			if resp != nil && resp.ReasonCode >= 0x80 {
				reason = resp.ReasonCode
			}
			connack := &protocol.ConnackPacket{
				ProtocolLevel: protocol.V50,
				ReasonCode:    reason,
			}
			data, _ := connack.Encode()
			return s.writeAndClose(c, ctx, data)
		}
		if resp != nil && resp.ReasonCode == protocol.ReasonContinueAuth {
			if resp.Properties == nil {
				resp.Properties = &protocol.Properties{AuthenticationMethod: authMethod}
			} else if resp.Properties.AuthenticationMethod == "" {
				resp.Properties.AuthenticationMethod = authMethod
			}
			if data, encErr := resp.Encode(); encErr == nil {
				_, _ = c.Write(data)
			}
			return gnet.None
		}
		ctx.SetPendingConnect(nil)
		return s.completeConnect(c, ctx, pending, resp)
	}

	if s.hookMgr != nil && s.hookMgr.HasAuthHooks() {
		hookCtx := s.newHookClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String(), ctx)
		resp, allow, err := s.hookMgr.FireAuth(hookCtx, p)
		if err != nil || !allow {
			reason := protocol.ReasonNotAuthorized
			if resp != nil && resp.ReasonCode >= 0x80 {
				reason = resp.ReasonCode
			}
			return s.sendV5DisconnectAndClose(c, ctx, reason)
		}
		if resp != nil {
			if data, encErr := resp.Encode(); encErr == nil {
				_, _ = c.Write(data)
			}
			return gnet.None
		}
		authResp := &protocol.AuthPacket{
			ReasonCode: protocol.ReasonSuccess,
			Properties: &protocol.Properties{
				AuthenticationMethod: authMethod,
			},
		}
		if data, encErr := authResp.Encode(); encErr == nil {
			_, _ = c.Write(data)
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
		ctx.SetCleanDisconnect(true)
	}
	if ctx.GetProtocolLevel() == protocol.V50 && p.Properties != nil && p.Properties.SessionExpiryInterval != nil {
		if ctx.InitialSessionExpiry == 0 && *p.Properties.SessionExpiryInterval > 0 {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
		}
		ctx.SessionExpirySeconds = *p.Properties.SessionExpiryInterval
	}
	return gnet.Close
}

func (s *Server) handleSubscribe(c ClientConn, ctx *ConnContext, p *protocol.SubscribePacket) gnet.Action {
	protoLevel := ctx.GetProtocolLevel()
	maxOutSize := ctx.GetMaxPacketSize()
	retCodes := make([]byte, len(p.Topics))
	allRetained, _ := s.store.GetAllRetained()
	var retainedToSend []*protocol.PublishPacket

	var subID int
	if protoLevel == protocol.V50 && p.Properties != nil && p.Properties.SubscriptionIdentifier != nil {
		subID = *p.Properties.SubscriptionIdentifier
	}

	subbedPersistent := false

	for i, sub := range p.Topics {
		if s.exceedsMaxTopicLevels(sub.Topic) {
			if protoLevel == protocol.V50 {
				retCodes[i] = protocol.ReasonTopicFilterInvalid
			} else {
				retCodes[i] = 0x80
			}
			continue
		}
		if s.hookMgr != nil && s.hookMgr.HasAuthorizeHooks() {
			hookCtx := s.newHookClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String(), ctx)
			allowed, err := s.hookMgr.FireAuthorize(hookCtx, hook.AuthActionSubscribe, sub.Topic)
			if err != nil || !allowed {
				if protoLevel == protocol.V50 {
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
			} else if s.cfg.MaxSubscriptions > 0 && len(subs) >= s.cfg.MaxSubscriptions {
				if protoLevel == protocol.V50 {
					retCodes[i] = protocol.ReasonQuotaExceeded
				} else {
					retCodes[i] = 0x80
				}
				continue
			}
			ctx.Session.AddSubscriptionOpt(sub.Topic, sub.QoS, opt)
			if !ctx.Session.CleanSession {
				subbedPersistent = true
			}
		}

		s.subscribeLocalRouter(sub.Topic, ctx.ClientID, sub.QoS, opt)

		if s.clusterMesh != nil && isNewSub {
			_ = s.clusterMesh.BroadcastRoute("", sub.Topic, 1)
		}

		if protoLevel == protocol.V50 {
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
			if protoLevel == protocol.V50 {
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
						hookCtx := s.newHookClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String(), ctx)
						allowed, err := s.hookMgr.FireAuthorize(hookCtx, hook.AuthActionSubscribe, rMsg.Topic)
						if err != nil || !allowed {
							continue
						}
					}
					rProps := rMsg.Properties.CloneForForward()
					if subID > 0 && protoLevel == protocol.V50 {
						if rProps == nil {
							rProps = &protocol.Properties{}
						}
						rProps.SubscriptionIdentifiers = []int{subID}
					}
					if s.hookMgr != nil && s.hookMgr.HasPublishHooks() {
						hookCtx := s.newHookClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String(), ctx)
						rPub := &protocol.PublishPacket{
							ProtocolLevel: protoLevel,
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
						ProtocolLevel: protoLevel,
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
		mu := s.clientLock(ctx.Session.ClientID)
		mu.Lock()
		s.persistSession(ctx.Session)
		mu.Unlock()
	}

	suback := &protocol.SubackPacket{
		ProtocolLevel: protoLevel,
		PacketID:      p.PacketID,
		ReturnCodes:   retCodes,
	}
	data, _ := suback.Encode()
	_, _ = c.Write(data)

	// Deliver retained messages after SUBACK
	now := time.Now()
	rm := ctx.GetClientReceiveMax()
	for _, outPub := range retainedToSend {
		if outPub.QoS > protocol.QoS0 && ctx.Session != nil {
			outPub.PacketID = 1
			encProbe, err := outPub.Encode()
			if err != nil {
				continue
			}
			if maxOutSize > 0 && uint32(len(encProbe)) > maxOutSize {
				continue
			}
			overflowRetained := func() {
				outPub.PacketID = 0
				if !ctx.Session.CleanSession && s.store != nil {
					_ = s.store.StoreOffline(ctx.ClientID, outPub)
					s.recordOfflineAdd(ctx.ClientID, 1)
				} else {
					ctx.Session.EnqueuePending(outPub)
				}
				ctx.hasOfflineOverflow.Store(true)
			}
			if rm > 0 && ctx.Session.Inflight.Len() >= int(rm) {
				overflowRetained()
				continue
			}
			pid, err := allocatePacketID(ctx.Session)
			if err != nil {
				overflowRetained()
				continue
			}
			outPub.PacketID = pid
			if err := s.pushInflight(ctx.Session, &session.InflightMessage{
				PacketID:   pid,
				Packet:     outPub,
				Timestamp:  now,
				ExpiryTime: expiryTimeFromProps(outPub.Properties, now),
			}); err != nil {
				ctx.Session.PacketIDs.Release(pid)
				overflowRetained()
				continue
			}
		}
		if enc, err := outPub.Encode(); err == nil {
			if maxOutSize > 0 && uint32(len(enc)) > maxOutSize {
				continue
			}
			_, _ = c.Write(enc)
			if s.hookMgr != nil {
				hookCtx := s.newHookClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String(), ctx)
				s.hookMgr.FireDelivered(hookCtx, outPub)
			}
		}
	}

	return gnet.None
}

func (s *Server) handleUnsubscribe(c ClientConn, ctx *ConnContext, p *protocol.UnsubscribePacket) gnet.Action {
	protoLevel := ctx.GetProtocolLevel()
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
		} else if protoLevel == protocol.V50 {
			reasonCodes[i] = protocol.ReasonNoSubscriptionExisted
		} else {
			reasonCodes[i] = protocol.ReasonSuccess
		}

		s.unsubscribeLocalRouter(topic, ctx.ClientID)
		if ctx.Session != nil {
			ctx.Session.RemoveSubscription(topic)
		}
		if s.clusterMesh != nil && existed {
			_ = s.clusterMesh.BroadcastRoute("", topic, 2)
		}
	}

	if changed && ctx.Session != nil && !ctx.Session.CleanSession {
		mu := s.clientLock(ctx.Session.ClientID)
		mu.Lock()
		s.persistSession(ctx.Session)
		mu.Unlock()
	}

	unsuback := &protocol.UnsubackPacket{
		ProtocolLevel: protoLevel,
		PacketID:      p.PacketID,
		ReasonCodes:   reasonCodes,
	}
	data, _ := unsuback.Encode()
	_, _ = c.Write(data)

	return gnet.None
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

// EvictLocalClient evicts any local live connection for clientID on cross-node session takeover.
func (s *Server) EvictLocalClient(clientID string) {
	if clientID == "" {
		return
	}
	var oldEntry *clientEntry
	var staleSubs map[string]byte
	var cleanup bool

	mu := s.clientLock(clientID)
	mu.Lock()
	if val, ok := s.conns.Load(clientID); ok {
		if entry, ok := val.(*clientEntry); ok && entry != nil && entry.ctx != nil {
			entry.ctx.evicted.Store(true)
			entry.ctx.closing.Store(true)
			s.conns.CompareAndDelete(clientID, entry)
			oldEntry = entry
		}
	}
	if val, loaded := s.pendingWills.LoadAndDelete(clientID); loaded {
		if wEntry, ok := val.(*willTimerEntry); ok {
			wEntry.Cancel()
		}
	}
	if sess, ok := s.sessionMgr.Get(clientID); ok && sess != nil {
		staleSubs = sess.GetSubscriptions()
		if sess.Inflight != nil {
			if cnt := sess.Inflight.Len(); cnt > 0 {
				s.metrics.SetInflightCount(s.inflightCount.Add(-int64(cnt)))
			}
		}
		if oldEntry != nil && oldEntry.ctx != nil && oldEntry.ctx.SessionGen != 0 {
			cleanup = s.sessionMgr.DeleteIfGen(clientID, oldEntry.ctx.SessionGen)
		} else {
			s.sessionMgr.Delete(clientID)
			cleanup = true
		}
	}
	mu.Unlock()

	if cleanup {
		s.cleanupExpiredSessionState(clientID, staleSubs)
	}
	if oldEntry != nil {
		s.asyncEvictConn(oldEntry)
	}
}

func (s *Server) handlePuback(c ClientConn, ctx *ConnContext, p *protocol.PubackPacket) gnet.Action {
	if ctx.Session != nil {
		if _, ok := s.ackMatchingInflight(ctx.Session, p.PacketID, session.InflightPublish); ok {
			ctx.Session.PacketIDs.Release(p.PacketID)
		}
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
