package server

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/pipeline"
	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/store"
)

func (s *Server) cachedMemStats() (allocMB, sysMB float64) {
	s.memStatsMu.Lock()
	defer s.memStatsMu.Unlock()
	if time.Since(s.memStatsAt) >= time.Second || s.memStatsAt.IsZero() {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		s.memAllocMB = float64(m.Alloc) / (1024 * 1024)
		s.memSysMB = float64(m.Sys) / (1024 * 1024)
		s.memStatsAt = time.Now()
	}
	return s.memAllocMB, s.memSysMB
}

// GetOverview returns real-time statistics and system telemetry.
func (s *Server) GetOverview() OverviewStats {
	allocMB, sysMB := s.cachedMemStats()

	nodeName := "standalone-node"
	if s.clusterMesh != nil {
		nodeName = s.clusterMesh.NodeID()
	}

	uptimeSec := int64(time.Since(s.startTime).Seconds())
	tcpConns := s.metrics.ConnsActiveTCP.Load()
	tlsConns := s.metrics.ConnsActiveTLS.Load()
	wsConns := s.metrics.ConnsActiveWS.Load()
	quicConns := s.metrics.ConnsActiveQUIC.Load()
	activeTotal := tcpConns + tlsConns + wsConns + quicConns

	subCount := int(s.activeSubsCount.Load())
	if subCount < 0 {
		subCount = 0
	}
	retainedCount := int(s.metrics.RetainedMessagesCount.Load())
	if retainedCount < 0 {
		retainedCount = 0
	}

	totalRecv := s.metrics.MsgsReceivedQoS0.Load() + s.metrics.MsgsReceivedQoS1.Load() + s.metrics.MsgsReceivedQoS2.Load()
	totalSent := s.metrics.MsgsSentQoS0.Load() + s.metrics.MsgsSentQoS1.Load() + s.metrics.MsgsSentQoS2.Load()

	clusterNodes := 1
	if s.clusterMesh != nil {
		clusterNodes = len(s.clusterMesh.Peers()) + 1
	}

	return OverviewStats{
		NodeName:          nodeName,
		Version:           s.buildVersion(),
		UptimeSeconds:     uptimeSec,
		ActiveConnections: activeTotal,
		TCPConnections:    tcpConns,
		TLSConnections:    tlsConns,
		WSConnections:     wsConns,
		QUICConnections:   quicConns,
		Subscriptions:     subCount,
		RetainedCount:     retainedCount,
		TotalMsgReceived:  totalRecv,
		TotalMsgSent:      totalSent,
		TotalBytesIn:      s.metrics.BytesReceivedTotal.Load(),
		TotalBytesOut:     s.metrics.BytesSentTotal.Load(),
		RateLimitDropped:  s.metrics.RateLimitDroppedConn.Load() + s.metrics.RateLimitDroppedPublish.Load(),
		ClusterNodesCount: clusterNodes,
		OS:                runtime.GOOS,
		Arch:              runtime.GOARCH,
		GoVersion:         runtime.Version(),
		Goroutines:        runtime.NumGoroutine(),
		MemoryAllocMB:     allocMB,
		MemorySysMB:       sysMB,
		NumCPU:            runtime.NumCPU(),
	}
}

func paginateBounds(page, limit, total int) (int, int, bool) {
	if page <= 0 {
		page = 1
	}
	if limit <= 0 {
		limit = 20
	}
	start := (page - 1) * limit
	if start >= total {
		return 0, 0, false
	}
	end := start + limit
	if end > total {
		end = total
	}
	return start, end, true
}

// GetClients returns a paginated and filtered list of active client connections.
func (s *Server) GetClients(page, limit int, query string) ([]ClientSummary, int) {
	var all []ClientSummary

	s.conns.Range(func(clientID string, entry *clientEntry) bool {
		if entry == nil {
			return true
		}

		username := ""
		transport := "tcp"
		proto := "MQTT 3.1.1"
		var connectedAt time.Time
		keepAlive := 0
		cleanSession := true
		subsCount := 0

		if entry.ctx != nil {
			username = entry.ctx.Username
			transport = entry.ctx.Transport
			if entry.ctx.GetProtocolLevel() == protocol.V50 {
				proto = "MQTT 5.0"
			}
			keepAlive = int(entry.ctx.GetKeepAlive().Seconds())
			if entry.ctx.Session != nil {
				connectedAt = entry.ctx.Session.ConnectedAt
				cleanSession = entry.ctx.Session.IsCleanSession()
				subsCount = entry.ctx.Session.SubscriptionCount()
			}
		}

		remoteAddr := ""
		if entry.conn != nil && entry.conn.RemoteAddr() != nil {
			remoteAddr = entry.conn.RemoteAddr().String()
		}

		// Filter
		if query != "" {
			q := strings.ToLower(query)
			if !strings.Contains(strings.ToLower(clientID), q) &&
				!strings.Contains(strings.ToLower(username), q) &&
				!strings.Contains(strings.ToLower(remoteAddr), q) &&
				!strings.Contains(strings.ToLower(transport), q) {
				return true
			}
		}

		all = append(all, ClientSummary{
			ClientID:      clientID,
			Username:      username,
			IPAddress:     remoteAddr,
			Protocol:      proto,
			Transport:     transport,
			ConnectedAt:   connectedAt,
			KeepAlive:     keepAlive,
			CleanSession:  cleanSession,
			Subscriptions: subsCount,
		})
		return true
	})

	// Stable sort by connected time desc
	sort.Slice(all, func(i, j int) bool {
		return all[i].ConnectedAt.After(all[j].ConnectedAt)
	})

	total := len(all)
	start, end, ok := paginateBounds(page, limit, total)
	if !ok {
		return []ClientSummary{}, total
	}

	return all[start:end], total
}

// GetClientDetail retrieves in-depth information about a specific client.
func (s *Server) GetClientDetail(clientID string) (*ClientDetail, bool) {
	entry, ok := s.conns.Load(clientID)
	if !ok {
		// Check if persistent session exists offline
		if sess, exists := s.sessionMgr.Get(clientID); exists && sess != nil {
			var subs []string
			for top := range sess.GetSubscriptions() {
				subs = append(subs, top)
			}
			return &ClientDetail{
				ClientSummary: ClientSummary{
					ClientID:      clientID,
					Username:      "",
					IPAddress:     "offline",
					Protocol:      "Offline Session",
					Transport:     "none",
					ConnectedAt:   sess.ConnectedAt,
					KeepAlive:     0,
					CleanSession:  sess.IsCleanSession(),
					Subscriptions: len(subs),
				},
				Subscriptions: subs,
				WillTopic:     "",
				IsTLS:         false,
			}, true
		}
		return nil, false
	}

	username := ""
	transport := "tcp"
	proto := "MQTT 3.1.1"
	var connectedAt time.Time
	keepAlive := 0
	cleanSession := true
	var subs []string
	willTopic := ""
	isTLS := false
	certCN := ""
	var certSANs []string

	if entry.ctx != nil {
		username = entry.ctx.Username
		transport = entry.ctx.Transport
		if entry.ctx.GetProtocolLevel() == protocol.V50 {
			proto = "MQTT 5.0"
		}
		keepAlive = int(entry.ctx.GetKeepAlive().Seconds())
		willTopic = entry.ctx.GetWillTopic()
		if entry.ctx.Session != nil {
			connectedAt = entry.ctx.Session.ConnectedAt
			cleanSession = entry.ctx.Session.IsCleanSession()
			for top := range entry.ctx.Session.GetSubscriptions() {
				subs = append(subs, top)
			}
		}
		isTLS = entry.ctx.IsTLS
		certCN, certSANs = entry.ctx.GetCertIdentity()
	}

	remoteAddr := ""
	if entry.conn != nil && entry.conn.RemoteAddr() != nil {
		remoteAddr = entry.conn.RemoteAddr().String()
	}

	return &ClientDetail{
		ClientSummary: ClientSummary{
			ClientID:      clientID,
			Username:      username,
			IPAddress:     remoteAddr,
			Protocol:      proto,
			Transport:     transport,
			ConnectedAt:   connectedAt,
			KeepAlive:     keepAlive,
			CleanSession:  cleanSession,
			Subscriptions: len(subs),
		},
		Subscriptions:  subs,
		WillTopic:      willTopic,
		IsTLS:          isTLS,
		ClientCertCN:   certCN,
		ClientCertSANs: certSANs,
	}, true
}

// KickClient forces disconnect of an active client.
func (s *Server) KickClient(clientID string) error {
	entry, ok := s.conns.Load(clientID)
	if !ok {
		return fmt.Errorf("client %q not found or not connected", clientID)
	}

	remoteAddr := ""
	if entry.conn != nil && entry.conn.RemoteAddr() != nil {
		remoteAddr = entry.conn.RemoteAddr().String()
	}

	if entry.conn != nil {
		if entry.ctx != nil && entry.ctx.GetProtocolLevel() == protocol.V50 {
			disc := &protocol.DisconnectPacket{ReasonCode: protocol.ReasonAdministrativeAction}
			if data, err := disc.Encode(); err == nil {
				_ = entry.conn.WriteAndClose(data)
			} else {
				_ = entry.conn.Close()
			}
		} else {
			_ = entry.conn.Close()
		}
	}
	s.closeClient(entry.ctx, remoteAddr, fmt.Errorf("administrative kick"))
	return nil
}

// GetSubscriptions returns all active subscriptions across the broker.
func (s *Server) GetSubscriptions(page, limit int, query string) ([]SubscriptionSummary, int) {
	allSubs := s.sessionMgr.GetAllSubscriptions()
	var all []SubscriptionSummary

	for _, subRec := range allSubs {
		if query != "" {
			q := strings.ToLower(query)
			if !strings.Contains(strings.ToLower(subRec.ClientID), q) && !strings.Contains(strings.ToLower(subRec.Topic), q) {
				continue
			}
		}
		all = append(all, SubscriptionSummary{
			ClientID: subRec.ClientID,
			Topic:    subRec.Topic,
			QoS:      subRec.QoS,
		})
	}

	sort.Slice(all, func(i, j int) bool {
		if all[i].Topic == all[j].Topic {
			return all[i].ClientID < all[j].ClientID
		}
		return all[i].Topic < all[j].Topic
	})

	total := len(all)
	start, end, ok := paginateBounds(page, limit, total)
	if !ok {
		return []SubscriptionSummary{}, total
	}

	return all[start:end], total
}

// UnsubscribeClient removes a specific subscription for a client.
func (s *Server) UnsubscribeClient(clientID, topic string) error {
	sess, ok := s.sessionMgr.Get(clientID)
	if !ok || sess == nil {
		return fmt.Errorf("client %q session not found", clientID)
	}
	subs := sess.GetSubscriptions()
	if _, exists := subs[topic]; !exists {
		return fmt.Errorf("client %q is not subscribed to %q", clientID, topic)
	}
	sess.RemoveSubscription(topic)
	s.activeSubsCount.Add(-1)
	s.unsubscribeLocalRouter(topic, clientID)
	if !sess.IsCleanSession() {
		mu := s.clientLock(clientID)
		mu.Lock()
		s.persistSession(sess)
		mu.Unlock()
	}
	if s.clusterMesh != nil {
		_ = s.clusterMesh.BroadcastRoute("", topic, 2)
	}
	return nil
}

// GetRetainedMessages returns all currently stored retained messages.
func (s *Server) GetRetainedMessages() ([]RetainedSummary, error) {
	if metaStore, ok := s.store.(store.RetainedMetaStore); ok {
		entries, err := metaStore.GetAllRetainedEntries()
		if err != nil {
			return nil, err
		}
		res := make([]RetainedSummary, 0, len(entries))
		for _, e := range entries {
			if e.Packet == nil {
				continue
			}
			updatedAt := e.SavedAt
			if updatedAt.IsZero() {
				updatedAt = time.Now()
			}
			res = append(res, RetainedSummary{
				Topic:     e.Packet.Topic,
				QoS:       e.Packet.QoS,
				Size:      len(e.Packet.Payload),
				Payload:   string(e.Packet.Payload),
				UpdatedAt: updatedAt,
			})
		}
		sort.Slice(res, func(i, j int) bool {
			return res[i].Topic < res[j].Topic
		})
		return res, nil
	}

	pkts, err := s.store.GetAllRetained()
	if err != nil {
		return nil, err
	}

	res := make([]RetainedSummary, 0, len(pkts))
	for _, p := range pkts {
		res = append(res, RetainedSummary{
			Topic:     p.Topic,
			QoS:       p.QoS,
			Size:      len(p.Payload),
			Payload:   string(p.Payload),
			UpdatedAt: time.Now(),
		})
	}

	sort.Slice(res, func(i, j int) bool {
		return res[i].Topic < res[j].Topic
	})

	return res, nil
}

// DeleteRetainedMessage deletes a retained message for a given topic.
func (s *Server) DeleteRetainedMessage(topic string) error {
	err := s.store.DeleteRetained(topic)
	if err == nil {
		s.updateRetainedMetric()
		if s.clusterMesh != nil {
			_ = s.clusterMesh.BroadcastRetained(&protocol.PublishPacket{
				Topic:  topic,
				Retain: true,
			}, true)
		}
	}
	return err
}

const internalPublisherID = "$internal"

// PublishMessage sends a message into the broker directly.
func (s *Server) PublishMessage(topic string, qos byte, retain bool, payload []byte) error {
	if topic == "" {
		return fmt.Errorf("topic cannot be empty")
	}

	pkt := &protocol.PublishPacket{
		ProtocolLevel: protocol.V311,
		Topic:         topic,
		QoS:           qos,
		Retain:        retain,
		Payload:       payload,
	}

	if s.hookMgr != nil && s.hookMgr.HasHooks() {
		hookCtx := hook.NewClientContext(internalPublisherID, internalPublisherID, "127.0.0.1")
		drop, err := s.hookMgr.FirePublish(hookCtx, pkt)
		if err != nil || drop {
			if err != nil {
				return err
			}
			return fmt.Errorf("message dropped by hook")
		}
	}

	if s.pipelineRouter != nil && s.pipelineRouter.HasPipelines() {
		pipeMsg := pipeline.AcquireMessage()
		pipeMsg.ClientID = internalPublisherID
		pipeMsg.Topic = topic
		pipeMsg.Payload = payload
		pipeMsg.QoS = qos

		err := s.pipelineRouter.Process(context.Background(), pipeMsg)
		topic = pipeMsg.Topic
		payload = pipeMsg.Payload
		pkt.Topic = topic
		pkt.Payload = payload
		pipeline.ReleaseMessage(pipeMsg)

		if err != nil {
			return err
		}
	}

	if retain {
		if len(payload) == 0 {
			_ = s.store.DeleteRetained(topic)
			if s.clusterMesh != nil {
				_ = s.clusterMesh.BroadcastRetained(pkt, true)
			}
		} else {
			_ = s.store.SetRetained(topic, pkt)
			if s.clusterMesh != nil {
				_ = s.clusterMesh.BroadcastRetained(pkt, false)
			}
		}
		s.updateRetainedMetric()
	}

	if s.pipeline != nil {
		s.pipeline.IngestDirect(internalPublisherID, topic, payload, qos)
	}

	var localSharedGroups map[string]bool
	var hasShared bool
	if s.clusterRouter != nil {
		localSharedGroups, hasShared = s.clusterRouter.RoutePublishToClusterScoped(pkt)
	}

	s.dispatchPublishScoped(pkt, internalPublisherID, false, hasShared, localSharedGroups)
	s.metrics.IncMsgReceived(qos)
	s.metrics.AddBytesReceived(len(payload))
	return nil
}

// GetListeners returns all active network listener states.
func (s *Server) GetListeners() []ListenerSummary {
	var list []ListenerSummary

	if s.listeners != nil {
		for _, l := range s.listeners.Listeners() {
			var activeConns int64
			switch l.Name() {
			case "tcp":
				activeConns = s.metrics.ConnsActiveTCP.Load()
			case "tls":
				activeConns = s.metrics.ConnsActiveTLS.Load()
			case "ws":
				activeConns = s.metrics.ConnsActiveWS.Load()
			case "quic":
				activeConns = s.metrics.ConnsActiveQUIC.Load()
			}

			addrStr := ""
			if l.Addr() != nil {
				addrStr = l.Addr().String()
			}

			list = append(list, ListenerSummary{
				Name:        l.Name(),
				Protocol:    l.Protocol(),
				Address:     addrStr,
				Status:      "running",
				ActiveConns: activeConns,
			})
		}
	}

	if len(list) == 0 {
		list = append(list, ListenerSummary{
			Name:        "tcp",
			Protocol:    "tcp",
			Address:     s.cfg.Addr,
			Status:      "running",
			ActiveConns: s.metrics.ConnsActiveTCP.Load(),
		})
	}

	return list
}

// GetClusterNodes returns gossip cluster mesh status.
func (s *Server) GetClusterNodes() ClusterSummary {
	if s.clusterMesh == nil {
		return ClusterSummary{
			SelfNodeID: "standalone-node",
			SelfAddr:   s.cfg.Addr,
			Nodes:      []ClusterNodeSummary{},
		}
	}

	var nodes []ClusterNodeSummary
	for _, p := range s.clusterMesh.GetPeersDetails() {
		if p.NodeID != s.clusterMesh.NodeID() {
			nodes = append(nodes, ClusterNodeSummary{
				NodeID:   p.NodeID,
				Address:  p.Addr,
				Status:   p.State,
				LastSeen: p.LastSeen,
			})
		}
	}

	return ClusterSummary{
		SelfNodeID: s.clusterMesh.NodeID(),
		SelfAddr:   s.clusterMesh.ListenAddr(),
		Nodes:      nodes,
	}
}

// GetPipelineStatus returns streaming pipeline spooler stats.
func (s *Server) GetPipelineStatus() *PipelineSummary {
	if s.pipeline == nil {
		return &PipelineSummary{
			Enabled: false,
		}
	}

	snap := s.pipeline.Snapshot()
	return &PipelineSummary{
		Enabled:        true,
		SinkDriver:     snap.SinkDriver,
		CircuitBreaker: snap.CircuitBreaker,
		IngestedTotal:  snap.IngestedTotal,
		DirectSent:     snap.DirectSent,
		SpooledTotal:   snap.SpooledTotal,
		DrainedTotal:   snap.DrainedTotal,
		DroppedTotal:   snap.DroppedTotal,
		DiskUsageMB:    snap.DiskUsageMB,
		MaxDiskQuotaGB: snap.MaxDiskQuotaGB,
	}
}

// GetRules returns all configured forwarding rules.
func (s *Server) GetRules() []pipeline.RuleStatus {
	if s.pipeline == nil {
		return nil
	}
	return s.pipeline.GetRules()
}

// GetRule finds a rule by ID.
func (s *Server) GetRule(id string) (*pipeline.RuleStatus, error) {
	if s.pipeline == nil {
		return nil, fmt.Errorf("pipeline not enabled")
	}
	return s.pipeline.GetRule(id)
}

// UpdateRule saves or inserts a forwarding rule.
func (s *Server) UpdateRule(r pipeline.Rule) error {
	if s.pipeline == nil {
		return fmt.Errorf("pipeline not enabled")
	}
	return s.pipeline.UpdateRule(r)
}

// DeleteRule deletes a rule by ID.
func (s *Server) DeleteRule(id string) error {
	if s.pipeline == nil {
		return fmt.Errorf("pipeline not enabled")
	}
	return s.pipeline.DeleteRule(id)
}

// PingRule probes network connectivity for a rule.
func (s *Server) PingRule(ctx context.Context, id string) (*pipeline.RulePingResult, error) {
	if s.pipeline == nil {
		return nil, fmt.Errorf("pipeline not enabled")
	}
	return s.pipeline.PingRule(ctx, id)
}

// TestMatchTopic tests if an MQTT topic triggers any configured rules.
func (s *Server) TestMatchTopic(topic string) []string {
	if s.pipeline == nil {
		return []string{}
	}
	return s.pipeline.TestMatchTopic(topic)
}

// GetBridges returns all configured external MQ bridges.
func (s *Server) GetBridges() []pipeline.BridgeStatus {
	if s.pipeline == nil {
		return nil
	}
	return s.pipeline.GetBridges()
}

// GetBridge finds a bridge by ID.
func (s *Server) GetBridge(id string) (*pipeline.BridgeStatus, error) {
	if s.pipeline == nil {
		return nil, fmt.Errorf("pipeline not enabled")
	}
	return s.pipeline.GetBridge(id)
}

// UpdateBridge updates an external MQ bridge.
func (s *Server) UpdateBridge(b pipeline.Bridge) error {
	if s.pipeline == nil {
		return fmt.Errorf("pipeline not enabled")
	}
	return s.pipeline.UpdateBridge(b)
}

// DeleteBridge deletes a bridge by ID.
func (s *Server) DeleteBridge(id string) error {
	if s.pipeline == nil {
		return fmt.Errorf("pipeline not enabled")
	}
	return s.pipeline.DeleteBridge(id)
}

// PingBridge actively probes an external MQ bridge.
func (s *Server) PingBridge(ctx context.Context, id string) (*pipeline.RulePingResult, error) {
	if s.pipeline == nil {
		return nil, fmt.Errorf("pipeline not enabled")
	}
	return s.pipeline.PingBridge(ctx, id)
}

// GetRegisteredDrivers returns all supported MQ sink drivers.
func (s *Server) GetRegisteredDrivers() []string {
	return pipeline.ListSinks()
}
