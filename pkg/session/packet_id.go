package session

import (
	"errors"
	"math/bits"
	"sync"
)

var (
	ErrNoAvailablePacketID = errors.New("no available packet identifier (inflight full)")
)

const (
	maxPacketIDWords  = 1024 // 1024 * 64 = 65,536 bits (IDs 0..65535)
	growPacketIDWords = 16   // 16 * 64 = 1,024 IDs (128 bytes) per growth step
)

// PacketIDAllocator manages MQTT 16-bit packet identifiers (1-65535).
// It uses a lazily-grown bitset ([]uint64) and hardware trailing-zero counting
// so idle or QoS 0 sessions use 0 bytes while active QoS 1/2 sessions still get
// O(1) allocation and deallocation.
type PacketIDAllocator struct {
	mu      sync.Mutex
	words   []uint64
	lastIdx int
}

// NewPacketIDAllocator initializes a lazy allocator (ID 0 is always reserved).
func NewPacketIDAllocator() *PacketIDAllocator {
	return &PacketIDAllocator{}
}

// Allocate acquires the next free PacketID (1-65535).
func (a *PacketIDAllocator) Allocate() (uint16, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	n := len(a.words)
	if n > 0 {
		start := a.lastIdx % n
		for i := 0; i < n; i++ {
			idx := (start + i) % n
			val := a.words[idx]
			if val != ^uint64(0) {
				tz := bits.TrailingZeros64(^val)
				id := uint16(idx*64 + tz)
				if id == 0 {
					continue
				}
				a.words[idx] |= 1 << tz
				a.lastIdx = idx
				return id, nil
			}
		}
	}

	if n >= maxPacketIDWords {
		return 0, ErrNoAvailablePacketID
	}

	newLen := n + growPacketIDWords
	if newLen > maxPacketIDWords {
		newLen = maxPacketIDWords
	}
	a.words = append(a.words, make([]uint64, newLen-n)...)
	if n == 0 {
		// ID 0 is reserved by MQTT spec
		a.words[0] |= 1
	}

	idx := n
	tz := bits.TrailingZeros64(^a.words[idx])
	a.words[idx] |= 1 << tz
	a.lastIdx = idx
	return uint16(idx*64 + tz), nil
}

// Release marks a PacketID as free again. ID 0 is reserved and ignored.
func (a *PacketIDAllocator) Release(id uint16) {
	if id == 0 {
		return
	}
	a.mu.Lock()
	idx := int(id / 64)
	if idx < len(a.words) {
		a.words[idx] &^= 1 << (id % 64)
	}
	a.mu.Unlock()
}

// IsInUse checks if a specific ID is currently allocated.
func (a *PacketIDAllocator) IsInUse(id uint16) bool {
	if id == 0 {
		return true
	}
	a.mu.Lock()
	idx := int(id / 64)
	inUse := idx < len(a.words) && (a.words[idx]&(1<<(id%64))) != 0
	a.mu.Unlock()
	return inUse
}

// MarkInUse marks a specific PacketID as allocated, growing the backing bitset up to idx+1
// (reserving bit 0 on word 0). Returns true if the ID was previously unused, false if it was
// already in use (or id == 0).
func (a *PacketIDAllocator) MarkInUse(id uint16) bool {
	if id == 0 {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	idx := int(id / 64)
	if oldLen := len(a.words); idx >= oldLen {
		a.words = append(a.words, make([]uint64, idx+1-oldLen)...)
		if oldLen == 0 {
			// ID 0 is reserved by MQTT spec
			a.words[0] |= 1
		}
	}
	bit := uint64(1) << (id % 64)
	if a.words[idx]&bit != 0 {
		return false
	}
	a.words[idx] |= bit
	return true
}

// Reset clears all allocated PacketIDs and frees the backing bitset.
func (a *PacketIDAllocator) Reset() {
	a.mu.Lock()
	a.words = nil
	a.lastIdx = 0
	a.mu.Unlock()
}
