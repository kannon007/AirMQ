package server

import (
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/session"
	"github.com/kannon007/AirMQ/pkg/store"
)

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
			encWire, err := outPub.Encode()
			if err != nil {
				continue
			}
			if maxOutSize > 0 && uint32(len(encWire)) > maxOutSize {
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
			protocol.PatchPublishPacketID(encWire, pid)
			_, _ = entry.conn.Write(encWire)
			s.metrics.IncMsgSent(outPub.QoS)
			s.metrics.AddBytesSent(len(encWire))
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
	entry, ok := s.conns.Load(ctx.ClientID)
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

