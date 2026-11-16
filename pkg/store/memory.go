package store

import (
	"sync"
	"time"

	"mqtt/pkg/protocol"
)

// MemoryStore is an ultra-fast in-memory implementation of MessageStore.
type MemoryStore struct {
	retainedMu sync.RWMutex
	retained   map[string]*StoredMessage

	offlineMu sync.RWMutex
	offline   map[string][]*StoredMessage

	sessionsMu sync.RWMutex
	sessions   map[string]*PersistedSession
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		retained: make(map[string]*StoredMessage),
		offline:  make(map[string][]*StoredMessage),
		sessions: make(map[string]*PersistedSession),
	}
}

func toStoredMessage(msg *protocol.PublishPacket, nowUnix int64) *StoredMessage {
	cloned := ClonePublishForStorage(msg)
	return &StoredMessage{
		Topic:      cloned.Topic,
		Payload:    cloned.Payload,
		QoS:        cloned.QoS,
		Retain:     cloned.Retain,
		PacketID:   cloned.PacketID,
		Properties: cloned.Properties,
		SavedAt:    nowUnix,
	}
}

func (m *MemoryStore) SetRetained(topic string, msg *protocol.PublishPacket) error {
	if msg == nil {
		return nil
	}
	sm := toStoredMessage(msg, time.Now().Unix())
	m.retainedMu.Lock()
	m.retained[topic] = sm
	m.retainedMu.Unlock()
	return nil
}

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

func (m *MemoryStore) DeleteRetained(topic string) error {
	m.retainedMu.Lock()
	delete(m.retained, topic)
	m.retainedMu.Unlock()
	return nil
}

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

func (m *MemoryStore) StoreOffline(clientID string, msg *protocol.PublishPacket) error {
	if msg == nil {
		return nil
	}
	sm := toStoredMessage(msg, time.Now().Unix())
	m.offlineMu.Lock()
	m.offline[clientID] = append(m.offline[clientID], sm)
	m.offlineMu.Unlock()
	return nil
}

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

func (m *MemoryStore) ClearOffline(clientID string) error {
	m.offlineMu.Lock()
	delete(m.offline, clientID)
	m.offlineMu.Unlock()
	return nil
}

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

func (m *MemoryStore) DeleteSession(clientID string) error {
	m.sessionsMu.Lock()
	delete(m.sessions, clientID)
	m.sessionsMu.Unlock()
	return nil
}

func (m *MemoryStore) LoadAllSessions() ([]*PersistedSession, error) {
	m.sessionsMu.RLock()
	defer m.sessionsMu.RUnlock()

	res := make([]*PersistedSession, 0, len(m.sessions))
	for _, sess := range m.sessions {
		res = append(res, clonePersistedSession(sess))
	}
	return res, nil
}

func (m *MemoryStore) Close() error {
	return nil
}
