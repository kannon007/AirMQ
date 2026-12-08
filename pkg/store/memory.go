package store

import (
	"sync"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

// MemoryStore is an ultra-fast in-memory implementation of MessageStore and OfflineBatchStore.
type MemoryStore struct {
	retainedMu sync.RWMutex
	retained   map[string]*StoredMessage

	offlineMu  sync.RWMutex
	offline    map[string][]*StoredMessage
	maxOffline int

	sessionsMu sync.RWMutex
	sessions   map[string]*PersistedSession
}

// NewMemoryStore initializes a new in-memory message and session store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		retained:   make(map[string]*StoredMessage),
		offline:    make(map[string][]*StoredMessage),
		maxOffline: DefaultMaxOfflinePerClient,
		sessions:   make(map[string]*PersistedSession),
	}
}

// SetMaxOfflinePerClient configures the maximum number of offline messages retained per client.
// Values <= 0 disable the per-client cap.
func (m *MemoryStore) SetMaxOfflinePerClient(limit int) {
	m.offlineMu.Lock()
	m.maxOffline = limit
	m.offlineMu.Unlock()
}

func toStoredMessage(msg *protocol.PublishPacket, now time.Time) *StoredMessage {
	cloned := ClonePublishForStorage(msg)
	return &StoredMessage{
		Topic:       cloned.Topic,
		Payload:     cloned.Payload,
		QoS:         cloned.QoS,
		Retain:      cloned.Retain,
		PacketID:    cloned.PacketID,
		Properties:  cloned.Properties,
		SavedAt:     now.Unix(),
		SavedAtNano: now.UnixNano(),
	}
}

// SetRetained stores or overwrites the retained message for topic.
func (m *MemoryStore) SetRetained(topic string, msg *protocol.PublishPacket) error {
	if msg == nil {
		return nil
	}
	sm := toStoredMessage(msg, time.Now())
	m.retainedMu.Lock()
	m.retained[topic] = sm
	m.retainedMu.Unlock()
	return nil
}

// GetRetained returns the non-expired retained message for topic, or nil if absent/expired.
func (m *MemoryStore) GetRetained(topic string) (*protocol.PublishPacket, error) {
	now := time.Now().Unix()
	m.retainedMu.RLock()
	sm, ok := m.retained[topic]
	if !ok {
		m.retainedMu.RUnlock()
		return nil, nil
	}
	pkt, valid := FilterAndDecrementExpiry(sm, now)
	m.retainedMu.RUnlock()

	if !valid {
		m.retainedMu.Lock()
		if curr, exists := m.retained[topic]; exists && curr == sm {
			delete(m.retained, topic)
		}
		m.retainedMu.Unlock()
		return nil, nil
	}
	return pkt, nil
}

// DeleteRetained removes any retained message stored for topic.
func (m *MemoryStore) DeleteRetained(topic string) error {
	m.retainedMu.Lock()
	delete(m.retained, topic)
	m.retainedMu.Unlock()
	return nil
}

// GetAllRetained returns all non-expired retained messages.
func (m *MemoryStore) GetAllRetained() ([]*protocol.PublishPacket, error) {
	now := time.Now().Unix()
	m.retainedMu.RLock()
	res := make([]*protocol.PublishPacket, 0, len(m.retained))
	var expired []string
	var expiredPtrs []*StoredMessage
	for topic, sm := range m.retained {
		if pkt, valid := FilterAndDecrementExpiry(sm, now); valid {
			res = append(res, pkt)
		} else {
			expired = append(expired, topic)
			expiredPtrs = append(expiredPtrs, sm)
		}
	}
	m.retainedMu.RUnlock()

	if len(expired) > 0 {
		m.retainedMu.Lock()
		for i, topic := range expired {
			if curr, exists := m.retained[topic]; exists && curr == expiredPtrs[i] {
				delete(m.retained, topic)
			}
		}
		m.retainedMu.Unlock()
	}
	return res, nil
}

// GetAllRetainedEntries returns all non-expired retained messages along with their SavedAt timestamps.
func (m *MemoryStore) GetAllRetainedEntries() ([]RetainedEntry, error) {
	now := time.Now().Unix()
	m.retainedMu.RLock()
	res := make([]RetainedEntry, 0, len(m.retained))
	var expired []string
	var expiredPtrs []*StoredMessage
	for topic, sm := range m.retained {
		if pkt, valid := FilterAndDecrementExpiry(sm, now); valid {
			res = append(res, RetainedEntry{
				Packet:  pkt,
				SavedAt: sm.savedAtTime(),
			})
		} else {
			expired = append(expired, topic)
			expiredPtrs = append(expiredPtrs, sm)
		}
	}
	m.retainedMu.RUnlock()

	if len(expired) > 0 {
		m.retainedMu.Lock()
		for i, topic := range expired {
			if curr, exists := m.retained[topic]; exists && curr == expiredPtrs[i] {
				delete(m.retained, topic)
			}
		}
		m.retainedMu.Unlock()
	}
	return res, nil
}

// StoreOffline appends an offline message for clientID, evicting the oldest entries
// if the per-client queue limit is reached.
func (m *MemoryStore) StoreOffline(clientID string, msg *protocol.PublishPacket) error {
	if msg == nil {
		return nil
	}
	sm := toStoredMessage(msg, time.Now())
	m.offlineMu.Lock()
	q := m.offline[clientID]
	if m.maxOffline > 0 && len(q) >= m.maxOffline {
		drop := len(q) - m.maxOffline + 1
		copy(q, q[drop:])
		for i := len(q) - drop; i < len(q); i++ {
			q[i] = nil
		}
		q = q[:len(q)-drop]
	}
	m.offline[clientID] = append(q, sm)
	m.offlineMu.Unlock()
	return nil
}

// FetchOffline pops and returns all non-expired offline messages for clientID.
func (m *MemoryStore) FetchOffline(clientID string) ([]*protocol.PublishPacket, error) {
	now := time.Now().Unix()
	m.offlineMu.Lock()
	sms := m.offline[clientID]
	delete(m.offline, clientID)
	m.offlineMu.Unlock()

	if len(sms) == 0 {
		return nil, nil
	}
	res := make([]*protocol.PublishPacket, 0, len(sms))
	for _, sm := range sms {
		if pkt, valid := FilterAndDecrementExpiry(sm, now); valid {
			res = append(res, pkt)
		}
	}
	return res, nil
}

// FetchOfflineBatch pops up to limit non-expired offline messages for clientID,
// deleting only the popped entries and reporting whether additional entries remain.
// When limit <= 0, no messages are popped and hasMore reports whether any messages are queued.
func (m *MemoryStore) FetchOfflineBatch(clientID string, limit int) ([]*protocol.PublishPacket, bool, error) {
	if limit <= 0 {
		m.offlineMu.RLock()
		hasMore := len(m.offline[clientID]) > 0
		m.offlineMu.RUnlock()
		return nil, hasMore, nil
	}
	now := time.Now().Unix()
	m.offlineMu.Lock()
	sms := m.offline[clientID]
	if len(sms) == 0 {
		m.offlineMu.Unlock()
		return nil, false, nil
	}

	res := make([]*protocol.PublishPacket, 0, min(limit, len(sms)))
	consumed := 0
	for consumed < len(sms) && len(res) < limit {
		sm := sms[consumed]
		consumed++
		if pkt, valid := FilterAndDecrementExpiry(sm, now); valid {
			res = append(res, pkt)
		}
	}

	var hasMore bool
	if consumed >= len(sms) {
		delete(m.offline, clientID)
		hasMore = false
	} else {
		rem := len(sms) - consumed
		copy(sms, sms[consumed:])
		for i := rem; i < len(sms); i++ {
			sms[i] = nil
		}
		m.offline[clientID] = sms[:rem]
		hasMore = true
	}
	m.offlineMu.Unlock()

	return res, hasMore, nil
}

// ClearOffline deletes all queued offline messages for clientID.
func (m *MemoryStore) ClearOffline(clientID string) error {
	m.offlineMu.Lock()
	delete(m.offline, clientID)
	m.offlineMu.Unlock()
	return nil
}

// SaveSession persists or updates a durable session snapshot.
func (m *MemoryStore) SaveSession(sess *PersistedSession) error {
	if sess == nil {
		return nil
	}
	cp := clonePersistedSession(sess)
	m.sessionsMu.Lock()
	m.sessions[sess.ClientID] = cp
	m.sessionsMu.Unlock()
	return nil
}

// DeleteSession removes the persisted session for clientID.
func (m *MemoryStore) DeleteSession(clientID string) error {
	m.sessionsMu.Lock()
	delete(m.sessions, clientID)
	m.sessionsMu.Unlock()
	return nil
}

// LoadAllSessions returns all persisted sessions.
func (m *MemoryStore) LoadAllSessions() ([]*PersistedSession, error) {
	m.sessionsMu.RLock()
	defer m.sessionsMu.RUnlock()

	res := make([]*PersistedSession, 0, len(m.sessions))
	for _, sess := range m.sessions {
		res = append(res, clonePersistedSession(sess))
	}
	return res, nil
}

// Close releases store resources.
func (m *MemoryStore) Close() error {
	return nil
}
