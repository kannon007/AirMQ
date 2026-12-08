package server

import (
	"fmt"
	"log"
	"time"

	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/pipeline"
	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/session"
	"github.com/kannon007/AirMQ/pkg/trie"
)

func (s *Server) handleSubscribe(c ClientConn, ctx *ConnContext, p *protocol.SubscribePacket) TransportAction {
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
		var encWire []byte
		if outPub.QoS > protocol.QoS0 && ctx.Session != nil {
			outPub.PacketID = 1
			var err error
			encWire, err = outPub.Encode()
			if err != nil {
				continue
			}
			if maxOutSize > 0 && uint32(len(encWire)) > maxOutSize {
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
			protocol.PatchPublishPacketID(encWire, pid)
		} else {
			var err error
			encWire, err = outPub.Encode()
			if err != nil {
				continue
			}
			if maxOutSize > 0 && uint32(len(encWire)) > maxOutSize {
				continue
			}
		}
		_, _ = c.Write(encWire)
		if s.hookMgr != nil {
			hookCtx := s.newHookClientContext(ctx.ClientID, ctx.Username, c.RemoteAddr().String(), ctx)
			s.hookMgr.FireDelivered(hookCtx, outPub)
		}
	}

	return ActionNone
}

func (s *Server) handleUnsubscribe(c ClientConn, ctx *ConnContext, p *protocol.UnsubscribePacket) TransportAction {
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

	return ActionNone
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
