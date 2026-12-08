package server

import (
	"sync"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/session"
	"github.com/kannon007/AirMQ/pkg/store"
)

// pendingDeadlines tracks absolute expiry deadlines for packets buffered in Session.PendingOutbound
// when MessageExpiryInterval is set, allowing accurate dwell-time deduction on drain.
var pendingDeadlines sync.Map // *protocol.PublishPacket -> time.Time

func recordPendingDeadline(pkt *protocol.PublishPacket, now time.Time) {
	if pkt == nil || pkt.Properties == nil || pkt.Properties.MessageExpiryInterval == nil {
		return
	}
	if _, exists := pendingDeadlines.Load(pkt); !exists {
		pendingDeadlines.Store(pkt, expiryTimeFromProps(pkt.Properties, now))
	}
}

func applyPendingDeadline(pkt *protocol.PublishPacket, now time.Time) (*protocol.Properties, time.Time, bool) {
	val, loaded := pendingDeadlines.LoadAndDelete(pkt)
	props := pkt.Properties.CloneForForward()
	if !loaded {
		return props, expiryTimeFromProps(props, now), true
	}
	deadline, _ := val.(time.Time)
	if deadline.IsZero() {
		return props, time.Time{}, true
	}
	if !now.Before(deadline) {
		return nil, deadline, false
	}
	rem := uint32(deadline.Sub(now).Seconds())
	if rem == 0 {
		rem = 1
	}
	if props == nil {
		props = &protocol.Properties{}
	}
	props.MessageExpiryInterval = &rem
	return props, deadline, true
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

func availInflightSlots(sess *session.Session, rm int) int {
	avail := 1024
	if sess != nil && sess.Inflight != nil {
		avail = 1024 - sess.Inflight.Len()
	}
	if rm > 0 {
		rmAvail := rm
		if sess != nil && sess.Inflight != nil {
			rmAvail = rm - sess.Inflight.Len()
		}
		if rmAvail < avail {
			avail = rmAvail
		}
	}
	return avail
}

// deliverOfflineForSessionLocked drains in-memory PendingOutbound first, then persistent offline store,
// while holding s.clientLock(entry.ctx.ClientID) to guarantee strict FIFO ordering.
func (s *Server) deliverOfflineForSessionLocked(entry *clientEntry, sess *session.Session) {
	if entry == nil || entry.ctx == nil || sess == nil {
		return
	}
	clientID := entry.ctx.ClientID
	rm := int(entry.ctx.GetClientReceiveMax())

	// 1. Drain headPending / PendingOutbound first to preserve head-of-line FIFO order
	for sess.HasPending() {
		avail := availInflightSlots(sess, rm)
		if avail <= 0 {
			entry.ctx.hasOfflineOverflow.Store(true)
			return
		}
		pending, hasMorePending := sess.DequeuePending(avail)
		if hasMorePending {
			entry.ctx.hasOfflineOverflow.Store(true)
		}
		if len(pending) > 0 {
			if !s.deliverOfflineSliceLocked(entry, pending) {
				return
			}
		}
		if !hasMorePending {
			break
		}
	}

	if s.store == nil || sess.IsCleanSession() {
		return
	}

	if batchStore, ok := s.store.(store.OfflineBatchStore); ok {
		for {
			avail := availInflightSlots(sess, rm)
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
				if !s.deliverOfflineSliceLocked(entry, msgs) {
					return
				}
			}
			if !hasMore || len(msgs) == 0 {
				return
			}
		}
	}

	offlineMsgs, err := s.store.FetchOffline(clientID)
	s.recordOfflineClear(clientID)
	if err == nil && len(offlineMsgs) > 0 {
		s.deliverOfflineSliceLocked(entry, offlineMsgs)
	}
}

// deliverOfflineSliceLocked delivers msgs in FIFO order while holding s.clientLock(entry.ctx.ClientID).
// Returns false if the inflight window filled up and remaining packets were prepended to headPending.
func (s *Server) deliverOfflineSliceLocked(entry *clientEntry, msgs []*protocol.PublishPacket) bool {
	if entry == nil || entry.ctx == nil || entry.ctx.Session == nil {
		return false
	}
	sess := entry.ctx.Session
	rm := entry.ctx.GetClientReceiveMax()
	maxOutSize := entry.ctx.GetMaxPacketSize()
	protoLevel := entry.ctx.GetProtocolLevel()
	now := time.Now()

	requeueHead := func(rem []*protocol.PublishPacket) {
		if len(rem) == 0 {
			return
		}
		for _, r := range rem {
			recordPendingDeadline(r, now)
		}
		// Prepend unsent head-of-line packets to headPending (NEVER StoreOffline at tail!)
		sess.PrependPending(rem)
		entry.ctx.hasOfflineOverflow.Store(true)
	}

	for i, msg := range msgs {
		if msg == nil {
			continue
		}
		if msg.QoS > protocol.QoS0 && rm > 0 && sess.Inflight.Len() >= int(rm) {
			requeueHead(msgs[i:])
			return false
		}
		fwdProps, expTime, valid := applyPendingDeadline(msg, now)
		if !valid {
			continue
		}
		outPub := &protocol.PublishPacket{
			ProtocolLevel: protoLevel,
			Topic:         msg.Topic,
			Payload:       msg.Payload,
			QoS:           msg.QoS,
			Retain:        msg.Retain,
			Properties:    fwdProps,
		}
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
				requeueHead(msgs[i:])
				return false
			}
			outPub.PacketID = pid
			if err := s.pushInflight(sess, &session.InflightMessage{
				PacketID:   pid,
				Packet:     outPub,
				Timestamp:  now,
				ExpiryTime: expTime,
			}); err != nil {
				sess.PacketIDs.Release(pid)
				requeueHead(msgs[i:])
				return false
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
	return true
}

func (s *Server) flushPendingOffline(ctx *ConnContext) {
	if ctx == nil || ctx.ClientID == "" || ctx.Session == nil {
		return
	}
	mu := s.clientLock(ctx.ClientID)
	mu.Lock()
	s.flushPendingOfflineLocked(ctx)
	mu.Unlock()
}

func (s *Server) flushPendingOfflineLocked(ctx *ConnContext) {
	if ctx == nil || ctx.ClientID == "" || ctx.Session == nil {
		return
	}
	sess := ctx.Session
	if !ctx.hasOfflineOverflow.Swap(false) && !sess.HasPending() {
		return
	}
	entry, ok := s.conns.Load(ctx.ClientID)
	if !ok || entry == nil || entry.ctx != ctx {
		return
	}

	rm := int(ctx.GetClientReceiveMax())

	// 1. Drain bounded in-memory headPending / PendingOutbound first
	if sess.HasPending() {
		avail := availInflightSlots(sess, rm)
		if avail <= 0 {
			ctx.hasOfflineOverflow.Store(true)
			return
		}
		pending, hasMorePending := sess.DequeuePending(avail)
		if hasMorePending {
			ctx.hasOfflineOverflow.Store(true)
		}
		if len(pending) > 0 {
			if !s.deliverOfflineSliceLocked(entry, pending) {
				return
			}
		}
		if hasMorePending {
			return
		}
	}

	// 2. Drain persistent offline store using O(1) OfflineBatchStore when supported
	if s.store == nil || sess.IsCleanSession() {
		return
	}
	avail := availInflightSlots(sess, rm)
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
			s.deliverOfflineSliceLocked(entry, msgs)
		}
		return
	}

	msgs, err := s.store.FetchOffline(ctx.ClientID)
	s.recordOfflineClear(ctx.ClientID)
	if err != nil || len(msgs) == 0 {
		return
	}
	s.deliverOfflineSliceLocked(entry, msgs)
}
