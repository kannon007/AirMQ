package session

import (
	"errors"
	"sync"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

var (
	ErrInflightFull = errors.New("inflight message queue is full")
)

// InflightState represents the delivery stage of an inflight QoS 1/2 message.
type InflightState uint8

const (
	// InflightPublish indicates the outbound PUBLISH has been sent and awaits PUBACK or PUBREC.
	InflightPublish InflightState = 0
	// InflightPubrel indicates the outbound PUBREL has been sent and awaits PUBCOMP.
	InflightPubrel InflightState = 1
)

// InflightMessage holds an unacknowledged QoS 1 or 2 packet.
type InflightMessage struct {
	PacketID   uint16
	Packet     *protocol.PublishPacket
	Timestamp  time.Time
	LastSentAt int64
	Retries    int
	PubrelSent bool
	ExpiryTime time.Time
}

func clonePublishPacket(p *protocol.PublishPacket) *protocol.PublishPacket {
	if p == nil {
		return nil
	}
	cp := *p
	if p.Payload != nil {
		cp.Payload = append([]byte(nil), p.Payload...)
	}
	if p.Properties != nil {
		cp.Properties = p.Properties.Clone()
	}
	return &cp
}

func cloneInflightMessage(msg *InflightMessage) *InflightMessage {
	if msg == nil {
		return nil
	}
	cp := *msg
	cp.Packet = clonePublishPacket(msg.Packet)
	return &cp
}

// InflightQueue is a thread-safe, bounded FIFO queue for inflight messages that supports
// out-of-order ACKs without stalling the sliding window.
type InflightQueue struct {
	mu       sync.Mutex
	capacity int
	byID     map[uint16]*InflightMessage
	order    []uint16
}

// NewInflightQueue initializes an inflight queue with a maximum capacity.
// Backing maps and slices are allocated lazily on first QoS 1/2 Push so idle/QoS 0
// sessions incur zero heap overhead.
func NewInflightQueue(capacity int) *InflightQueue {
	if capacity <= 0 {
		capacity = 65535
	}
	return &InflightQueue{
		capacity: capacity,
	}
}

// Push appends an inflight message to the tail of the queue.
func (iq *InflightQueue) Push(msg *InflightMessage) error {
	if msg == nil {
		return nil
	}
	iq.mu.Lock()
	defer iq.mu.Unlock()

	if iq.byID == nil {
		iq.byID = make(map[uint16]*InflightMessage, 8)
	}
	if _, exists := iq.byID[msg.PacketID]; !exists {
		if len(iq.byID) >= iq.capacity {
			return ErrInflightFull
		}
		iq.order = append(iq.order, msg.PacketID)
	}
	if msg.LastSentAt == 0 {
		msg.LastSentAt = time.Now().UnixNano()
	}
	iq.byID[msg.PacketID] = msg
	return nil
}

// Ack removes the message associated with packetID upon receiving PUBACK or PUBCOMP,
// immediately freeing capacity even when ACKs arrive out of order.
func (iq *InflightQueue) Ack(packetID uint16) (*InflightMessage, bool) {
	iq.mu.Lock()
	defer iq.mu.Unlock()

	msg, exists := iq.byID[packetID]
	if !exists {
		return nil, false
	}
	iq.removeLocked(packetID)
	return msg, true
}

// AckMatching removes and returns the inflight message for packetID only if its state matches expectedState.
func (iq *InflightQueue) AckMatching(packetID uint16, expectedState InflightState) (*InflightMessage, bool) {
	iq.mu.Lock()
	defer iq.mu.Unlock()

	msg, exists := iq.byID[packetID]
	if !exists {
		return nil, false
	}
	state := InflightPublish
	if msg.PubrelSent {
		state = InflightPubrel
	}
	if state != expectedState {
		return nil, false
	}
	iq.removeLocked(packetID)
	return msg, true
}

func (iq *InflightQueue) removeLocked(packetID uint16) {
	delete(iq.byID, packetID)

	for len(iq.order) > 0 {
		if _, ok := iq.byID[iq.order[0]]; ok {
			break
		}
		iq.order = iq.order[1:]
	}
	if len(iq.order) == 0 {
		iq.order = iq.order[:0]
	} else if len(iq.order) > 2*len(iq.byID)+64 {
		compacted := iq.order[:0]
		for _, id := range iq.order {
			if _, ok := iq.byID[id]; ok {
				compacted = append(compacted, id)
			}
		}
		iq.order = compacted
	}
}

// MarkPubrel marks the QoS 2 inflight message as having sent PUBREL.
func (iq *InflightQueue) MarkPubrel(packetID uint16) (*InflightMessage, bool) {
	iq.mu.Lock()
	defer iq.mu.Unlock()

	msg, exists := iq.byID[packetID]
	if !exists {
		return nil, false
	}
	msg.PubrelSent = true
	return msg, true
}

// Len returns the current count of pending inflight messages.
func (iq *InflightQueue) Len() int {
	iq.mu.Lock()
	c := len(iq.byID)
	iq.mu.Unlock()
	return c
}

// GetPending returns a deep-copied snapshot of all unacknowledged inflight messages in FIFO order.
func (iq *InflightQueue) GetPending() []*InflightMessage {
	return iq.Snapshot()
}

// PrepareReconnect prepares inflight messages for replay upon client reconnect.
// Under iq.mu, it updates LastSentAt = now.UnixNano() and increments Retries on up to maxWindow
// entries (returning deep-copied snapshots in FIFO order). Any entries beyond maxWindow (when
// maxWindow > 0) are removed from the queue and their cloned PublishPackets are returned in
// overflow in FIFO order.
func (iq *InflightQueue) PrepareReconnect(now time.Time, maxWindow int) (replay []*InflightMessage, overflow []*protocol.PublishPacket) {
	if now.IsZero() {
		now = time.Now()
	}
	nowNano := now.UnixNano()

	iq.mu.Lock()
	defer iq.mu.Unlock()

	if len(iq.byID) == 0 {
		return nil, nil
	}

	capHint := len(iq.byID)
	if maxWindow > 0 && capHint > maxWindow {
		capHint = maxWindow
	}
	replay = make([]*InflightMessage, 0, capHint)
	keptOrder := make([]uint16, 0, capHint)

	for _, id := range iq.order {
		msg, ok := iq.byID[id]
		if !ok || msg == nil {
			continue
		}
		if maxWindow > 0 && len(replay) >= maxWindow {
			delete(iq.byID, id)
			if msg.Packet != nil {
				overflow = append(overflow, clonePublishPacket(msg.Packet))
			}
			continue
		}
		msg.LastSentAt = nowNano
		msg.Retries++
		replay = append(replay, cloneInflightMessage(msg))
		keptOrder = append(keptOrder, id)
	}
	iq.order = keptOrder
	return replay, overflow
}

// DueForRetransmit returns copies of all inflight messages whose LastSentAt is older than
// retryAfter relative to now, updating LastSentAt on the stored messages to now.
func (iq *InflightQueue) DueForRetransmit(now time.Time, retryAfter time.Duration) []*InflightMessage {
	if now.IsZero() {
		now = time.Now()
	}
	nowNano := now.UnixNano()
	threshold := retryAfter.Nanoseconds()
	if threshold < 0 {
		threshold = 0
	}

	iq.mu.Lock()
	defer iq.mu.Unlock()

	var due []*InflightMessage
	for _, id := range iq.order {
		msg, ok := iq.byID[id]
		if !ok || msg == nil {
			continue
		}
		if msg.LastSentAt == 0 || nowNano-msg.LastSentAt >= threshold {
			msg.LastSentAt = nowNano
			due = append(due, cloneInflightMessage(msg))
		}
	}
	return due
}

// Snapshot returns an ordered slice of deep-copied inflight messages safe for persistence or inspection.
func (iq *InflightQueue) Snapshot() []*InflightMessage {
	iq.mu.Lock()
	defer iq.mu.Unlock()
	res := make([]*InflightMessage, 0, len(iq.byID))
	for _, id := range iq.order {
		if msg, ok := iq.byID[id]; ok && msg != nil {
			res = append(res, cloneInflightMessage(msg))
		}
	}
	return res
}

// Restore replaces the queue contents with copies of msgs in FIFO order.
func (iq *InflightQueue) Restore(msgs []*InflightMessage) {
	iq.mu.Lock()
	defer iq.mu.Unlock()

	if iq.byID != nil {
		clear(iq.byID)
	}
	iq.order = iq.order[:0]
	if len(msgs) > 0 && iq.byID == nil {
		iq.byID = make(map[uint16]*InflightMessage, len(msgs))
	}
	nowNano := time.Now().UnixNano()
	for _, msg := range msgs {
		if msg == nil || msg.PacketID == 0 {
			continue
		}
		if _, exists := iq.byID[msg.PacketID]; !exists && len(iq.byID) >= iq.capacity {
			break
		}
		cp := cloneInflightMessage(msg)
		if cp.LastSentAt == 0 {
			cp.LastSentAt = nowNano
		}
		if _, exists := iq.byID[cp.PacketID]; !exists {
			iq.order = append(iq.order, cp.PacketID)
		}
		iq.byID[cp.PacketID] = cp
	}
}

// DrainAll removes and returns all pending inflight messages in FIFO order.
func (iq *InflightQueue) DrainAll() []*InflightMessage {
	iq.mu.Lock()
	defer iq.mu.Unlock()
	if len(iq.byID) == 0 {
		return nil
	}
	res := make([]*InflightMessage, 0, len(iq.byID))
	for _, id := range iq.order {
		if msg, ok := iq.byID[id]; ok {
			res = append(res, msg)
		}
	}
	if iq.byID != nil {
		clear(iq.byID)
	}
	iq.order = iq.order[:0]
	return res
}
