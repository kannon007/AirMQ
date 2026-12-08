package server

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/pipeline"
	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/session"
	"github.com/kannon007/AirMQ/pkg/trie"
)

func publishWireLen(p *protocol.PublishPacket, protoLevel byte) int {
	if p == nil {
		return 0
	}
	remLen := 2 + len(p.Topic) + len(p.Payload)
	if p.QoS > protocol.QoS0 {
		remLen += 2
	}
	if protoLevel == protocol.V50 {
		remLen += len(protocol.EncodeProperties(p.Properties))
	}
	varLen := 1
	switch {
	case remLen >= 2097152:
		varLen = 4
	case remLen >= 16384:
		varLen = 3
	case remLen >= 128:
		varLen = 2
	}
	return 1 + varLen + remLen
}

func (s *Server) fastDispatchQoS0(ctx *ConnContext, topic string, payload []byte, v3WireOwned []byte) {
	if s.hasInternalSubs.Load() {
		s.notifyInternalSubscribers(topic, payload)
	}
	var subScratch [32]trie.Subscriber
	subscribers := s.router.MatchForSenderInto(topic, ctx.ClientID, subScratch[:0], s.isClientOnline)
	if len(subscribers) == 0 {
		return
	}
	s.fastDispatchQoS0Matched(ctx, topic, payload, v3WireOwned, nil, subscribers)
}

// fastDispatchQoS0Matched delivers an already-matched QoS 0 publish to subscribers.
func (s *Server) fastDispatchQoS0Matched(ctx *ConnContext, topic string, payload []byte, v3WireOwned []byte, rawV3Wire []byte, subscribers []trie.Subscriber) {
	var cachedV3 []byte
	var cachedV5 []byte

	for _, sub := range subscribers {
		if sub.NoLocal && sub.ClientID == ctx.ClientID {
			continue
		}
		entry, ok := s.conns.Load(sub.ClientID)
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
			} else if rawV3Wire != nil {
				wireBytes = rawV3Wire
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

func (s *Server) handlePublish(c ClientConn, ctx *ConnContext, p *protocol.PublishPacket) TransportAction {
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
		return ActionClose
	}

	// Rate limiting on incoming publish
	if s.pubLimiter != nil && !s.pubLimiter.Allow(ctx.ClientID) {
		s.metrics.IncRateLimitDropped("publish")
		if protoLevel == protocol.V50 {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonQuotaExceeded)
		}
		return ActionNone
	}

	s.metrics.IncMsgReceived(p.QoS)
	s.metrics.AddBytesReceived(publishWireLen(p, protoLevel))

	// For QoS 2, enforce session-scoped ReceiveMaximum & duplicate detection BEFORE hooks/pipeline
	// so duplicate QoS 2 packets never re-trigger hooks or dispatch.
	if p.QoS == protocol.QoS2 && ctx.Session != nil {
		isDup, allowed := ctx.Session.TryAddQoS2Incoming(p.PacketID, p, brokerReceiveMax)
		if !allowed {
			return s.sendV5DisconnectAndClose(c, ctx, protocol.ReasonReceiveMaximumExceeded)
		}
		if isDup {
			if !p.Dup {
				if protoLevel == protocol.V50 {
					pubrec := &protocol.PubrecPacket{
						ProtocolLevel: protocol.V50,
						PacketID:      p.PacketID,
						ReasonCode:    protocol.ReasonPacketIdentifierInUse,
					}
					data, _ := pubrec.Encode()
					_, _ = c.Write(data)
				}
				return ActionNone
			}
			pubrec := &protocol.PubrecPacket{
				ProtocolLevel: protoLevel,
				PacketID:      p.PacketID,
				ReasonCode:    protocol.ReasonSuccess,
			}
			data, _ := pubrec.Encode()
			_, _ = c.Write(data)
			return ActionNone
		}
	}

	releaseQoS2OnReject := func() {
		if p.QoS == protocol.QoS2 && ctx.Session != nil {
			ctx.Session.ReleaseQoS2Incoming(p.PacketID)
		}
	}

	if s.hookMgr != nil && s.hookMgr.HasAuthorizeHooks() {
		hookCtx := s.newHookClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String(), ctx)
		allow, err := s.hookMgr.FireAuthorize(hookCtx, hook.AuthActionPublish, p.Topic)
		if err != nil || !allow {
			releaseQoS2OnReject()
			if p.QoS == protocol.QoS1 && protoLevel == protocol.V50 {
				puback := &protocol.PubackPacket{
					ProtocolLevel: protocol.V50,
					PacketID:      p.PacketID,
					ReasonCode:    protocol.ReasonNotAuthorized,
				}
				data, _ := puback.Encode()
				_, _ = c.Write(data)
			} else if p.QoS == protocol.QoS2 && protoLevel == protocol.V50 {
				pubrec := &protocol.PubrecPacket{
					ProtocolLevel: protocol.V50,
					PacketID:      p.PacketID,
					ReasonCode:    protocol.ReasonNotAuthorized,
				}
				data, _ := pubrec.Encode()
				_, _ = c.Write(data)
			}
			return ActionNone
		}
	}

	if s.hookMgr != nil && s.hookMgr.HasPublishHooks() {
		hookCtx := s.newHookClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String(), ctx)
		drop, err := s.hookMgr.FirePublish(hookCtx, p)
		if err != nil || drop {
			releaseQoS2OnReject()
			return ActionNone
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
			releaseQoS2OnReject()
			if errors.Is(err, pipeline.ErrUnauthorized) {
				if p.QoS == protocol.QoS1 {
					puback := &protocol.PubackPacket{
						ProtocolLevel: protoLevel,
						PacketID:      p.PacketID,
						ReasonCode:    protocol.ReasonNotAuthorized,
					}
					data, _ := puback.Encode()
					_, _ = c.Write(data)
				} else if p.QoS == protocol.QoS2 && protoLevel == protocol.V50 {
					pubrec := &protocol.PubrecPacket{
						ProtocolLevel: protocol.V50,
						PacketID:      p.PacketID,
						ReasonCode:    protocol.ReasonNotAuthorized,
					}
					data, _ := pubrec.Encode()
					_, _ = c.Write(data)
				}
			}
			return ActionNone
		}
	}

	// QoS 1 response: Send PUBACK immediately
	if p.QoS == protocol.QoS1 {
		puback := &protocol.PubackPacket{
			ProtocolLevel: protoLevel,
			PacketID:      p.PacketID,
			ReasonCode:    protocol.ReasonSuccess,
		}
		data, _ := puback.Encode()
		_, _ = c.Write(data)
	}

	// QoS 2 response: Already recorded in Session via TryAddQoS2Incoming; reply PUBREC and wait for PUBREL
	if p.QoS == protocol.QoS2 {
		pubrec := &protocol.PubrecPacket{
			ProtocolLevel: protoLevel,
			PacketID:      p.PacketID,
			ReasonCode:    protocol.ReasonSuccess,
		}
		data, _ := pubrec.Encode()
		_, _ = c.Write(data)
		return ActionNone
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

	return ActionNone
}

func (s *Server) storeSubscriberOffline(subClientID string, p *protocol.PublishPacket, grantedQoS byte, fwdProps *protocol.Properties) {
	if s.store == nil || grantedQoS == protocol.QoS0 {
		return
	}
	sess, ok := s.sessionMgr.Get(subClientID)
	if !ok || sess == nil || sess.IsCleanSession() {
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

func (s *Server) matchScopedSubscribers(topic, senderClientID string, scopedShared bool, allowedSharedGroups map[string]bool) []trie.Subscriber {
	if !scopedShared && !s.hasSharedSubs.Load() {
		var scratch [32]trie.Subscriber
		m := s.router.MatchForSenderInto(topic, senderClientID, scratch[:0], s.isClientOnline)
		if len(m) == 0 {
			return nil
		}
		out := make([]trie.Subscriber, len(m))
		copy(out, m)
		return out
	}
	if !scopedShared && s.clusterMesh == nil {
		var scratch [32]trie.Subscriber
		m := s.router.MatchForSenderInto(topic, senderClientID, scratch[:0], s.isClientOnline)
		if len(m) == 0 {
			return nil
		}
		out := make([]trie.Subscriber, len(m))
		copy(out, m)
		return out
	}

	var regScratch [32]trie.Subscriber
	regMatched := s.regularRouter.MatchForSenderInto(topic, senderClientID, regScratch[:0], s.isClientOnline)
	if len(allowedSharedGroups) == 0 {
		if len(regMatched) == 0 {
			return nil
		}
		out := make([]trie.Subscriber, len(regMatched))
		copy(out, regMatched)
		return out
	}

	type scopedSubKey struct {
		clientID   string
		shareGroup string
	}
	merged := make(map[scopedSubKey]trie.Subscriber, len(regMatched)+len(allowedSharedGroups))
	for _, sub := range regMatched {
		k := scopedSubKey{clientID: sub.ClientID, shareGroup: sub.ShareGroup}
		if prev, ok := merged[k]; ok {
			merged[k] = mergeMatchedSubscriber(prev, sub)
		} else {
			merged[k] = sub
		}
	}

	s.sharedMu.RLock()
	var shScratch [8]trie.Subscriber
	for grp := range allowedSharedGroups {
		gr := s.sharedRouters[grp]
		if gr == nil {
			continue
		}
		for _, sub := range gr.MatchForSenderInto(topic, senderClientID, shScratch[:0], s.isClientOnline) {
			k := scopedSubKey{clientID: sub.ClientID, shareGroup: sub.ShareGroup}
			if prev, ok := merged[k]; ok {
				merged[k] = mergeMatchedSubscriber(prev, sub)
			} else {
				merged[k] = sub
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

	var subScratch [32]trie.Subscriber
	var subscribers []trie.Subscriber
	if fromCluster {
		subscribers = s.matchScopedSubscribers(p.Topic, senderClientID, true, allowedSharedGroups)
	} else if scopedShared {
		subscribers = s.matchScopedSubscribers(p.Topic, senderClientID, true, allowedSharedGroups)
	} else {
		subscribers = s.router.MatchForSenderInto(p.Topic, senderClientID, subScratch[:0], s.isClientOnline)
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

		entry, ok := s.conns.Load(sub.ClientID)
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
			s.metrics.AddBytesSent(len(wireBytes))
			if hasHooks {
				var remoteAddr string
				if entry.conn != nil && entry.conn.RemoteAddr() != nil {
					remoteAddr = entry.conn.RemoteAddr().String()
				}
				hookCtx := s.newHookClientContext(sub.ClientID, "", remoteAddr, entry.ctx)
				s.hookMgr.FireDelivered(hookCtx, outPub)
			}
		} else {
			// Single-pass QoS 1/2 encode: encode once with placeholder PacketID=1,
			// validate MaxPacketSize, then acquire per-client lock for strict FIFO ordering.
			outPub.PacketID = 1
			encWire, err := outPub.Encode()
			if err != nil {
				continue
			}
			if maxOutSize > 0 && uint32(len(encWire)) > maxOutSize {
				continue
			}

			sent := false
			mu := s.clientLock(sub.ClientID)
			mu.Lock()

			curEntry, online := s.conns.Load(sub.ClientID)
			if !online || curEntry == nil {
				mu.Unlock()
				s.storeSubscriberOffline(sub.ClientID, p, grantedQoS, fwdProps)
				continue
			}

			overflowLocked := func(sess *session.Session) {
				if !sess.IsCleanSession() && s.store != nil {
					s.storeSubscriberOffline(sub.ClientID, p, grantedQoS, fwdProps)
				} else {
					outPub.PacketID = 0
					recordPendingDeadline(outPub, now)
					sess.EnqueuePending(outPub)
				}
				if curEntry.ctx != nil {
					curEntry.ctx.hasOfflineOverflow.Store(true)
				}
			}

			if sess, ok := s.sessionMgr.Get(sub.ClientID); ok && sess != nil {
				// Strict FIFO: if pending/offline messages are already queued ahead, enqueue behind them.
				if sess.HasPending() || (curEntry.ctx != nil && curEntry.ctx.hasOfflineOverflow.Load()) {
					overflowLocked(sess)
					mu.Unlock()
					continue
				}
				if curEntry.ctx != nil {
					if rm := curEntry.ctx.GetClientReceiveMax(); rm > 0 && sess.Inflight.Len() >= int(rm) {
						overflowLocked(sess)
						mu.Unlock()
						continue
					}
				}
				pid, err := allocatePacketID(sess)
				if err != nil {
					overflowLocked(sess)
					mu.Unlock()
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
					overflowLocked(sess)
					mu.Unlock()
					continue
				}
				protocol.PatchPublishPacketID(encWire, pid)
			}
			_, _ = curEntry.conn.Write(encWire)
			sent = true
			mu.Unlock()

			if sent {
				s.metrics.IncMsgSent(grantedQoS)
				s.metrics.AddBytesSent(len(encWire))
				if hasHooks {
					var remoteAddr string
					if curEntry.conn != nil && curEntry.conn.RemoteAddr() != nil {
						remoteAddr = curEntry.conn.RemoteAddr().String()
					}
					hookCtx := s.newHookClientContext(sub.ClientID, "", remoteAddr, curEntry.ctx)
					s.hookMgr.FireDelivered(hookCtx, outPub)
				}
			}
		}
	}
}

func (s *Server) handlePubrec(c ClientConn, ctx *ConnContext, p *protocol.PubrecPacket) TransportAction {
	protoLevel := ctx.GetProtocolLevel()
	if protoLevel == protocol.V50 && p.ReasonCode >= 0x80 {
		if ctx.Session != nil {
			mu := s.clientLock(ctx.ClientID)
			mu.Lock()
			if _, ok := s.ackMatchingInflight(ctx.Session, p.PacketID, session.InflightPublish); ok {
				ctx.Session.PacketIDs.Release(p.PacketID)
			}
			s.flushPendingOfflineLocked(ctx)
			mu.Unlock()
		}
		return ActionNone
	}
	if ctx.Session != nil && ctx.Session.Inflight != nil {
		ctx.Session.Inflight.MarkPubrel(p.PacketID)
	}
	pubrel := &protocol.PubrelPacket{
		ProtocolLevel: protoLevel,
		PacketID:      p.PacketID,
		ReasonCode:    protocol.ReasonSuccess,
	}
	data, _ := pubrel.Encode()
	_, _ = c.Write(data)
	return ActionNone
}

func (s *Server) handlePubrel(c ClientConn, ctx *ConnContext, p *protocol.PubrelPacket) TransportAction {
	protoLevel := ctx.GetProtocolLevel()
	var storedPub *protocol.PublishPacket
	var found bool
	if ctx.Session != nil {
		storedPub, found = ctx.Session.ReleaseQoS2Incoming(p.PacketID)
	}

	if !found {
		reason := protocol.ReasonSuccess
		if protoLevel == protocol.V50 {
			reason = protocol.ReasonPacketIdentifierNotFound
		}
		pubcomp := &protocol.PubcompPacket{
			ProtocolLevel: protoLevel,
			PacketID:      p.PacketID,
			ReasonCode:    reason,
		}
		data, _ := pubcomp.Encode()
		_, _ = c.Write(data)
		return ActionNone
	}

	pubcomp := &protocol.PubcompPacket{
		ProtocolLevel: protoLevel,
		PacketID:      p.PacketID,
		ReasonCode:    protocol.ReasonSuccess,
	}
	data, _ := pubcomp.Encode()
	_, _ = c.Write(data)

	// Recovered QoS 2 packet ID without stored payload: complete handshake without re-dispatching
	if storedPub == nil {
		return ActionNone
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
	return ActionNone
}

func (s *Server) handlePubcomp(c ClientConn, ctx *ConnContext, p *protocol.PubcompPacket) TransportAction {
	if ctx.Session != nil {
		mu := s.clientLock(ctx.ClientID)
		mu.Lock()
		if _, ok := s.ackMatchingInflight(ctx.Session, p.PacketID, session.InflightPubrel); ok {
			ctx.Session.PacketIDs.Release(p.PacketID)
		}
		s.flushPendingOfflineLocked(ctx)
		mu.Unlock()
	}
	return ActionNone
}

func (s *Server) handlePuback(c ClientConn, ctx *ConnContext, p *protocol.PubackPacket) TransportAction {
	if ctx.Session != nil {
		mu := s.clientLock(ctx.ClientID)
		mu.Lock()
		if _, ok := s.ackMatchingInflight(ctx.Session, p.PacketID, session.InflightPublish); ok {
			ctx.Session.PacketIDs.Release(p.PacketID)
		}
		s.flushPendingOfflineLocked(ctx)
		mu.Unlock()
	}
	return ActionNone
}
