package session

import (
	"errors"
	"sync"
	"time"

	"mqtt/pkg/protocol"
)

var (
	ErrInflightFull = errors.New("inflight message queue is full")
)

// InflightMessage holds an unacknowledged QoS 1 or 2 packet.
type InflightMessage struct {
	PacketID   uint16
	Packet     *protocol.PublishPacket
	Timestamp  time.Time
	Retries    int
	PubrelSent bool
	ExpiryTime time.Time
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
func NewInflightQueue(capacity int) *InflightQueue {
	if capacity <= 0 {
		capacity = 65535
	}
	prealloc := capacity
	if prealloc > 1024 {
		prealloc = 1024
	}
	return &InflightQueue{
		capacity: capacity,
		byID:     make(map[uint16]*InflightMessage, prealloc),
		order:    make([]uint16, 0, prealloc),
	}
}

// Push appends an inflight message to the tail of the queue.
func (iq *InflightQueue) Push(msg *InflightMessage) error {
	if msg == nil {
		return nil
	}
	iq.mu.Lock()
	defer iq.mu.Unlock()

	if _, exists := iq.byID[msg.PacketID]; !exists {
		if len(iq.byID) >= iq.capacity {
			return ErrInflightFull
		}
		iq.order = append(iq.order, msg.PacketID)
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

	return msg, true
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

// GetPending returns a snapshot of all unacknowledged inflight messages in order.
func (iq *InflightQueue) GetPending() []*InflightMessage {
	iq.mu.Lock()
	defer iq.mu.Unlock()
	res := make([]*InflightMessage, 0, len(iq.byID))
	for _, id := range iq.order {
		if msg, ok := iq.byID[id]; ok {
			res = append(res, msg)
		}
	}
	return res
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
	clear(iq.byID)
	iq.order = iq.order[:0]
	return res
}
