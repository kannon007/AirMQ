package server

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/kannon007/AirMQ/pkg/cluster"
	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/pipeline"
	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/session"
	"github.com/kannon007/AirMQ/pkg/store"
	"github.com/kannon007/AirMQ/pkg/trie"
)

func (s *Server) releaseConnMetric(ctx *ConnContext) {
	if ctx != nil && ctx.connCounted.CompareAndSwap(true, false) {
		s.metrics.DecConnActive(ctx.Transport)
	}
}

func (s *Server) publishWill(willPub *protocol.PublishPacket, senderID, username, remoteAddr, certCN string, certSANs []string) {
	if willPub == nil {
		return
	}
	hookCtx := hook.NewClientContext(senderID, username, remoteAddr)
	hookCtx.ClientCertCN = certCN
	if len(certSANs) > 0 {
		hookCtx.ClientCertSANs = append([]string(nil), certSANs...)
	}
	if certCN != "" {
		hookCtx.SetMeta("cert_cn", certCN)
	}
	if len(certSANs) > 0 {
		hookCtx.SetMeta("cert_sans", append([]string(nil), certSANs...))
	}

	if s.hookMgr != nil && s.hookMgr.HasAuthorizeHooks() {
		allowed, err := s.hookMgr.FireAuthorize(hookCtx, hook.AuthActionPublish, willPub.Topic)
		if err != nil || !allowed {
			return
		}
	}
	if s.hookMgr != nil && s.hookMgr.HasPublishHooks() {
		drop, err := s.hookMgr.FirePublish(hookCtx, willPub)
		if err != nil || drop {
			return
		}
	}
	if s.pipelineRouter != nil && s.pipelineRouter.HasPipelines() {
		pipeMsg := pipeline.AcquireMessage()
		pipeMsg.ClientID = senderID
		pipeMsg.Username = username
		pipeMsg.Topic = willPub.Topic
		pipeMsg.Payload = willPub.Payload
		pipeMsg.QoS = willPub.QoS

		err := s.pipelineRouter.Process(context.Background(), pipeMsg)
		willPub.Topic = pipeMsg.Topic
		willPub.Payload = pipeMsg.Payload
		pipeline.ReleaseMessage(pipeMsg)
		if err != nil {
			return
		}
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
	certCN, certSANs := ctx.GetCertIdentity()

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
	ctx.mu.Lock()
	willTopic := ctx.WillTopic
	if !s.shuttingDown.Load() && !cleanDisc && willTopic != "" {
		ctx.WillTopic = "" // Prevent duplicate firing
	}
	ctx.mu.Unlock()

	if !s.shuttingDown.Load() && !cleanDisc && willTopic != "" {
		var willDelay uint32
		if ctx.WillProperties != nil && ctx.WillProperties.WillDelayInterval != nil {
			willDelay = *ctx.WillProperties.WillDelayInterval
		}
		willPub := &protocol.PublishPacket{
			Topic:      willTopic,
			Payload:    append([]byte(nil), ctx.WillMessage...),
			QoS:        ctx.WillQoS,
			Retain:     ctx.WillRetain,
			Properties: ctx.WillProperties.CloneForForward(),
		}

		protoLevel := ctx.GetProtocolLevel()
		sessExpiry := ctx.GetSessionExpiry()
		if protoLevel == protocol.V50 && willDelay > 0 && sessExpiry > 0 {
			if sessExpiry < willDelay {
				willDelay = sessExpiry
			}
			clientID := ctx.ClientID
			username := ctx.Username
			entry := &willTimerEntry{
				pkt:        willPub,
				clientID:   clientID,
				username:   username,
				remoteAddr: remoteAddr,
				certCN:     certCN,
				certSANs:   certSANs,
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
				s.publishWill(willPub, entry.clientID, entry.username, entry.remoteAddr, entry.certCN, entry.certSANs)
			})
			s.pendingWills.Store(clientID, entry)
		} else {
			immediateWill = willPub
		}
	}

	// MQTT session lifecycle handling on disconnect guarded by generation token
	var expiredSubs map[string]byte
	var persistentSubs map[string]byte
	var cleanupClientID string
	if ctx.Session != nil {
		protoLevel := ctx.GetProtocolLevel()
		sessExpiry := ctx.GetSessionExpiry()
		willPersist := (protoLevel <= protocol.V311 && !ctx.Session.IsCleanSession()) ||
			(protoLevel == protocol.V50 && sessExpiry > 0)
		if willPersist {
			expiry := sessExpiry
			if protoLevel <= protocol.V311 {
				expiry = 0xFFFFFFFF
			}
			if ctx.Session.SetDisconnectedIfGen(ctx.SessionGen) {
				ctx.Session.SetDisconnected(time.Now(), expiry)
				s.persistSession(ctx.Session)
				persistentSubs = ctx.Session.GetSubscriptions()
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
	} else if len(persistentSubs) > 0 {
		s.notifyClusterSharedPresence(persistentSubs)
	}
	s.hookMgr.FireDisconnect(hookCtx, err)
	if immediateWill != nil {
		s.publishWill(immediateWill, ctx.ClientID, ctx.Username, remoteAddr, certCN, certSANs)
	}
}

func (s *Server) writeAndClose(c ClientConn, ctx *ConnContext, data []byte) TransportAction {
	if ctx != nil {
		ctx.closing.Store(true)
	}
	if len(data) > 0 {
		_ = c.WriteAndClose(data)
	} else {
		_ = c.Close()
	}
	if _, isGnet := c.(*gnetClientConn); isGnet {
		return ActionNone
	}
	return ActionClose
}

func (s *Server) sendV5DisconnectAndClose(c ClientConn, ctx *ConnContext, reason byte) TransportAction {
	if ctx != nil && ctx.GetProtocolLevel() == protocol.V50 {
		if !ctx.IsAuthed() {
			// [MQTT-3.14.0-1]: Broker MUST NOT send DISCONNECT before CONNACK
			connack := &protocol.ConnackPacket{
				ProtocolLevel: protocol.V50,
				ReasonCode:    reason,
			}
			data, _ := connack.Encode()
			return s.writeAndClose(c, ctx, data)
		}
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
	return ActionClose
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

func (s *Server) handlePacket(c ClientConn, ctx *ConnContext, pkt protocol.Packet) TransportAction {
	if ctx != nil && ctx.closing.Load() {
		return ActionClose
	}
	if !ctx.IsAuthed() {
		switch p := pkt.(type) {
		case *protocol.ConnectPacket:
			return s.handleConnect(c, ctx, p)
		case *protocol.AuthPacket:
			if ctx.GetProtocolLevel() == protocol.V50 && ctx.GetAuthMethod() != "" {
				return s.handleAuth(c, ctx, p)
			}
			return ActionClose
		default:
			return ActionClose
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
	return ActionNone
}

func (s *Server) handleConnect(c ClientConn, ctx *ConnContext, p *protocol.ConnectPacket) TransportAction {
	// Reject duplicate CONNECT packets per MQTT-3.1.0-2
	if ctx.IsAuthed() || ctx.GetPendingConnect() != nil {
		return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
	}

	ctx.SetProtocolLevel(p.ProtocolLevel)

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
		if p.ProtocolLevel == protocol.V50 || (p.ProtocolLevel <= protocol.V311 && p.CleanSession) {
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
		ctx.mu.Lock()
		ctx.WillTopic = p.WillTopic
		ctx.WillMessage = p.WillMessage
		ctx.WillQoS = p.WillQoS
		ctx.WillRetain = p.WillRetain
		ctx.WillProperties = p.WillProperties
		ctx.mu.Unlock()
	}

	// MQTT 5.0 properties from CONNECT
	if p.Properties != nil {
		if p.Properties.SessionExpiryInterval != nil {
			ctx.SetSessionExpiry(*p.Properties.SessionExpiryInterval)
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
	if p.ProtocolLevel <= protocol.V311 && !p.CleanSession {
		ctx.SetSessionExpiry(0xFFFFFFFF)
	}
	ctx.InitialSessionExpiry = ctx.GetSessionExpiry()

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

	// LWT ACL authorization at CONNECT time
	if p.WillFlag && s.hookMgr != nil && s.hookMgr.HasAuthorizeHooks() {
		willAllowed, willErr := s.hookMgr.FireAuthorize(hookCtx, hook.AuthActionPublish, p.WillTopic)
		if willErr != nil || !willAllowed {
			s.metrics.IncConnect("auth_failed")
			connack := &protocol.ConnackPacket{
				ProtocolLevel: p.ProtocolLevel,
				ReturnCode:    protocol.CodeNotAuthorized,
				ReasonCode:    protocol.ReasonNotAuthorized,
			}
			data, _ := connack.Encode()
			return s.writeAndClose(c, ctx, data)
		}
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
			return ActionNone
		}
		return s.completeConnect(c, ctx, p, resp)
	}

	return s.completeConnect(c, ctx, p, nil)
}

func (s *Server) restoreHandedOffSessionLocked(hp *cluster.SessionHandoffPayload) []string {
	if hp == nil || hp.Session == nil || hp.Session.ClientID == "" {
		return nil
	}
	ps := hp.Session
	now := time.Now()
	sess := session.NewSession(ps.ClientID, ps.CleanSession)
	sess.IsConnected = false
	sess.ExpiryInterval = ps.ExpiryInterval
	if ps.DisconnectedAt > 0 {
		sess.DisconnectedAt = time.Unix(ps.DisconnectedAt, 0)
	}
	var addedTopics []string
	for topic, psub := range ps.Subscriptions {
		opt := trie.SubOption{
			NoLocal:           psub.NoLocal,
			RetainAsPublished: psub.RetainAsPublished,
			RetainHandling:    psub.RetainHandling,
			SubscriptionID:    psub.SubscriptionID,
		}
		sess.AddSubscriptionOpt(topic, psub.QoS, opt)
		s.subscribeLocalRouter(topic, ps.ClientID, psub.QoS, opt)
		addedTopics = append(addedTopics, topic)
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
			s.metrics.SetInflightCount(s.inflightCount.Add(int64(cnt)))
		}
	}
	if len(ps.QoS2Packets) > 0 {
		sess.RestoreQoS2Packets(ps.QoS2Packets)
	} else if len(ps.QoS2Inflight) > 0 {
		sess.RestoreQoS2Inflight(ps.QoS2Inflight)
	}
	if len(hp.Offline) > 0 {
		for _, off := range hp.Offline {
			if off == nil {
				continue
			}
			recordPendingDeadline(off, now)
		}
		sess.PrependPending(hp.Offline)
	}
	s.sessionMgr.RestoreSession(sess)
	return addedTopics
}

func (s *Server) completeConnect(c ClientConn, ctx *ConnContext, p *protocol.ConnectPacket, authResp *protocol.AuthPacket) TransportAction {
	s.metrics.IncConnect("success")

	cleanStart := p.CleanStart
	if p.ProtocolLevel <= protocol.V311 {
		cleanStart = p.CleanSession
	}
	sessExpiry := ctx.GetSessionExpiry()
	willPersist := (p.ProtocolLevel <= protocol.V311 && !p.CleanSession) ||
		(p.ProtocolLevel == protocol.V50 && sessExpiry > 0)

	// Cluster Option A: if CleanStart=false and no local non-expired session exists,
	// request atomic session handoff from peers before acquiring local session.
	var handedOff *cluster.SessionHandoffPayload
	if !cleanStart && s.clusterMesh != nil {
		localSess, exists := s.sessionMgr.Get(p.ClientID)
		if !exists || localSess == nil || localSess.IsExpired(time.Now()) {
			if hp, found := s.clusterMesh.RequestSessionHandoff(p.ClientID, 500*time.Millisecond); found {
				handedOff = hp
			}
		}
	}

	var oldEntryToClose *clientEntry
	var handedOffTopics []string

	mu := s.clientLock(p.ClientID)
	mu.Lock()

	// Cancel any pending delayed Will timer for this ClientID upon reconnect
	if val, loaded := s.pendingWills.LoadAndDelete(p.ClientID); loaded {
		if entry, ok := val.(*willTimerEntry); ok {
			entry.Cancel()
		}
	}

	// Clean old router/store state UNDER mu.Lock() BEFORE persisting any new session
	if oldSess, ok := s.sessionMgr.Get(p.ClientID); ok {
		if cleanStart || oldSess.IsExpired(time.Now()) {
			staleSubs := oldSess.GetSubscriptions()
			if oldSess.Inflight != nil {
				if cnt := oldSess.Inflight.Len(); cnt > 0 {
					s.metrics.SetInflightCount(s.inflightCount.Add(-int64(cnt)))
				}
			}
			s.cleanupExpiredSessionState(p.ClientID, staleSubs)
		}
	} else if cleanStart {
		s.cleanupExpiredSessionState(p.ClientID, nil)
	}

	if handedOff != nil {
		if cur, exists := s.sessionMgr.Get(p.ClientID); !exists || cur == nil || cur.IsExpired(time.Now()) {
			handedOffTopics = s.restoreHandedOffSessionLocked(handedOff)
		}
	}

	// Evict existing connection with duplicate ClientID safely under per-ClientID mutex
	if oldEntry, ok := s.conns.Load(p.ClientID); ok && oldEntry != nil && oldEntry.ctx != nil {
		oldEntry.ctx.evicted.Store(true)
		oldEntry.ctx.closing.Store(true)
		oldEntryToClose = oldEntry
	}

	sess, sessionPresent := s.sessionMgr.AcquireSession(p.ClientID, cleanStart, willPersist, sessExpiry)
	gen := s.sessionGen.Add(1)
	sess.SetGeneration(gen)

	ctx.SessionGen = gen
	ctx.ClientID = p.ClientID
	ctx.Username = p.Username
	ctx.SetKeepAlive(time.Duration(p.KeepAlive) * time.Second)
	ctx.Session = sess
	ctx.SetAuthed(true)
	s.unauthedConns.Delete(c)

	entry := &clientEntry{conn: c, ctx: ctx}
	ctx.entry = entry
	s.conns.Store(p.ClientID, entry)

	if willPersist {
		s.persistSession(sess)
	}
	resumedSubs := sess.GetSubscriptions()
	connectNano := ctx.ConnectedAt.UnixNano()
	mu.Unlock()

	if oldEntryToClose != nil {
		s.asyncEvictConn(oldEntryToClose)
	}
	if s.clusterMesh != nil {
		for _, topic := range handedOffTopics {
			_ = s.clusterMesh.BroadcastRoute("", topic, 1)
		}
		if len(resumedSubs) > 0 {
			s.notifyClusterSharedPresence(resumedSubs)
		}
		_ = s.clusterMesh.BroadcastClientKickAt(p.ClientID, connectNano)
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

	// Replay inflight and offline messages in strict FIFO order only when resuming an existing session
	if sessionPresent {
		now := time.Now()
		rm := int(ctx.GetClientReceiveMax())
		maxOutSize := ctx.GetMaxPacketSize()
		protoLevel := ctx.GetProtocolLevel()

		mu.Lock()
		if sess.Inflight != nil {
			replay, overflow := sess.Inflight.PrepareReconnect(now, rm)
			if len(overflow) > 0 {
				s.metrics.SetInflightCount(s.inflightCount.Add(-int64(len(overflow))))
				for _, pkt := range overflow {
					if pkt == nil {
						continue
					}
					if pkt.PacketID != 0 {
						sess.PacketIDs.Release(pkt.PacketID)
						pkt.PacketID = 0
					}
					pkt.Dup = false
					recordPendingDeadline(pkt, now)
				}
				// Prepend overflow ahead of existing pending/offline to preserve strict FIFO order
				sess.PrependPending(overflow)
				ctx.hasOfflineOverflow.Store(true)
			}

			for _, inflight := range replay {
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
						ProtocolLevel: protoLevel,
						PacketID:      inflight.PacketID,
						ReasonCode:    protocol.ReasonSuccess,
					}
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
					_, _ = c.Write(enc)
				}
			}
		}

		s.deliverOfflineForSessionLocked(entry, sess)
		mu.Unlock()
	} else if s.store != nil {
		_ = s.store.ClearOffline(p.ClientID)
		s.recordOfflineClear(p.ClientID)
		if !willPersist {
			_ = s.store.DeleteSession(p.ClientID)
		}
	}

	return ActionNone
}

func (s *Server) handleAuth(c ClientConn, ctx *ConnContext, p *protocol.AuthPacket) TransportAction {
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
			return ActionNone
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
			return ActionNone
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
		return ActionNone
	}

	authResp := &protocol.AuthPacket{
		ReasonCode: protocol.ReasonSuccess,
	}
	data, _ := authResp.Encode()
	_, _ = c.Write(data)
	return ActionNone
}

func (s *Server) handleDisconnect(c ClientConn, ctx *ConnContext, p *protocol.DisconnectPacket) TransportAction {
	if p.ReasonCode != protocol.ReasonDisconnectWithWill {
		ctx.SetCleanDisconnect(true)
	}
	if ctx.GetProtocolLevel() == protocol.V50 && p.Properties != nil && p.Properties.SessionExpiryInterval != nil {
		if ctx.InitialSessionExpiry == 0 && *p.Properties.SessionExpiryInterval > 0 {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonProtocolError)
		}
		ctx.SetSessionExpiry(*p.Properties.SessionExpiryInterval)
	}
	return ActionClose
}

// EvictLocalClient evicts any local live connection for clientID on cross-node session takeover.
func (s *Server) EvictLocalClient(clientID string) {
	s.EvictLocalClientAt(clientID, 0)
}

// EvictLocalClientAt evicts any local live connection for clientID if its ConnectedAt is not newer
// than kickTimeNano, ensuring stale out-of-order cluster kicks never kill newer connections.
func (s *Server) EvictLocalClientAt(clientID string, kickTimeNano int64) {
	if clientID == "" {
		return
	}
	var oldEntry *clientEntry
	var staleSubs map[string]byte
	var cleanup bool

	mu := s.clientLock(clientID)
	mu.Lock()
	if entry, ok := s.conns.Load(clientID); ok && entry != nil && entry.ctx != nil {
		if kickTimeNano > 0 && entry.ctx.ConnectedAt.UnixNano() > kickTimeNano {
			// Local connection is newer than this kick; ignore stale kick.
			mu.Unlock()
			return
		}
		entry.ctx.evicted.Store(true)
		entry.ctx.closing.Store(true)
		s.conns.CompareAndDelete(clientID, entry)
		oldEntry = entry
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

// ExportAndDeleteSession atomically exports a persistent session (subscriptions, inflight, QoS2,
// pending & offline packets) and removes it from this node for cross-node session handoff.
func (s *Server) ExportAndDeleteSession(clientID string) (*cluster.SessionHandoffPayload, bool) {
	if clientID == "" {
		return nil, false
	}

	var oldEntry *clientEntry
	var staleSubs map[string]byte
	var payload *cluster.SessionHandoffPayload

	mu := s.clientLock(clientID)
	mu.Lock()

	sess, ok := s.sessionMgr.Get(clientID)
	if !ok || sess == nil || sess.IsCleanSession() || sess.IsExpired(time.Now()) {
		mu.Unlock()
		return nil, false
	}

	if entry, online := s.conns.Load(clientID); online && entry != nil && entry.ctx != nil {
		entry.ctx.evicted.Store(true)
		entry.ctx.closing.Store(true)
		s.conns.CompareAndDelete(clientID, entry)
		oldEntry = entry
	}
	if val, loaded := s.pendingWills.LoadAndDelete(clientID); loaded {
		if wEntry, ok := val.(*willTimerEntry); ok {
			wEntry.Cancel()
		}
	}

	ps := s.buildPersistedSession(sess)
	var offline []*protocol.PublishPacket
	if pending, _ := sess.DequeuePending(0); len(pending) > 0 {
		offline = append(offline, pending...)
	}
	if s.store != nil {
		if storedOff, err := s.store.FetchOffline(clientID); err == nil && len(storedOff) > 0 {
			offline = append(offline, storedOff...)
		}
		s.recordOfflineClear(clientID)
	}

	staleSubs = sess.GetSubscriptions()
	if sess.Inflight != nil {
		if cnt := sess.Inflight.Len(); cnt > 0 {
			s.metrics.SetInflightCount(s.inflightCount.Add(-int64(cnt)))
		}
	}
	s.sessionMgr.Delete(clientID)
	s.cleanupExpiredSessionState(clientID, staleSubs)
	payload = &cluster.SessionHandoffPayload{
		Session: ps,
		Offline: offline,
	}
	mu.Unlock()

	if oldEntry != nil {
		s.asyncEvictConn(oldEntry)
	}
	return payload, true
}
