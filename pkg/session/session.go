package session

import (
	"hash/fnv"
	"sync"
	"time"

	"mqtt/pkg/protocol"
	"mqtt/pkg/trie"
)

// Session represents the MQTT client state across network disconnects.
type Session struct {
	mu             sync.RWMutex
	ClientID       string
	CleanSession   bool
	Subscriptions  map[string]byte // TopicFilter -> Granted QoS
	subOpts        map[string]trie.SubOption
	Inflight       *InflightQueue
	PacketIDs      *PacketIDAllocator
	QoS2Inflight   map[uint16]*protocol.PublishPacket // Incoming QoS 2 packets awaiting PUBREL
	ConnectedAt    time.Time
	LastActiveAt   time.Time
	DisconnectedAt time.Time
	ExpiryInterval uint32
	IsConnected    bool
}

// NewSession creates an active or clean session for a client.
func NewSession(clientID string, cleanSession bool) *Session {
	now := time.Now()
	return &Session{
		ClientID:      clientID,
		CleanSession:  cleanSession,
		Subscriptions: make(map[string]byte),
		subOpts:       make(map[string]trie.SubOption),
		Inflight:      NewInflightQueue(1024),
		PacketIDs:     NewPacketIDAllocator(),
		QoS2Inflight:  make(map[uint16]*protocol.PublishPacket),
		ConnectedAt:   now,
		LastActiveAt:  now,
		IsConnected:   true,
	}
}

// AddQoS2Incoming records an incoming QoS 2 PUBLISH packet awaiting PUBREL.
func (s *Session) AddQoS2Incoming(pid uint16, p *protocol.PublishPacket) {
	s.mu.Lock()
	if s.QoS2Inflight == nil {
		s.QoS2Inflight = make(map[uint16]*protocol.PublishPacket)
	}
	s.QoS2Inflight[pid] = p
	s.mu.Unlock()
}

// ReleaseQoS2Incoming releases and returns the stored QoS 2 message when PUBREL arrives.
func (s *Session) ReleaseQoS2Incoming(pid uint16) (*protocol.PublishPacket, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.QoS2Inflight == nil {
		return nil, false
	}
	p, exists := s.QoS2Inflight[pid]
	if exists {
		delete(s.QoS2Inflight, pid)
	}
	return p, exists
}

// AddSubscription updates or records a topic subscription on the session.
func (s *Session) AddSubscription(topic string, qos byte) {
	s.AddSubscriptionOpt(topic, qos, trie.SubOption{})
}

// AddSubscriptionOpt updates or records a topic subscription with full MQTT 5.0 options.
func (s *Session) AddSubscriptionOpt(topic string, qos byte, opt trie.SubOption) {
	s.mu.Lock()
	if s.Subscriptions == nil {
		s.Subscriptions = make(map[string]byte)
	}
	if s.subOpts == nil {
		s.subOpts = make(map[string]trie.SubOption)
	}
	s.Subscriptions[topic] = qos
	s.subOpts[topic] = opt
	s.mu.Unlock()
}

// RemoveSubscription deletes a topic subscription from the session.
func (s *Session) RemoveSubscription(topic string) {
	s.mu.Lock()
	delete(s.Subscriptions, topic)
	delete(s.subOpts, topic)
	s.mu.Unlock()
}

// GetSubscriptions returns a snapshot of all active subscriptions.
func (s *Session) GetSubscriptions() map[string]byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	res := make(map[string]byte, len(s.Subscriptions))
	for k, v := range s.Subscriptions {
		res[k] = v
	}
	return res
}

// GetSubscriptionOpts returns a snapshot of all active subscription options keyed by topic filter.
func (s *Session) GetSubscriptionOpts() map[string]trie.SubOption {
	s.mu.RLock()
	defer s.mu.RUnlock()
	res := make(map[string]trie.SubOption, len(s.Subscriptions))
	for k := range s.Subscriptions {
		res[k] = s.subOpts[k]
	}
	return res
}

// SetConnected marks the session as actively connected.
func (s *Session) SetConnected() {
	s.mu.Lock()
	s.IsConnected = true
	s.LastActiveAt = time.Now()
	s.DisconnectedAt = time.Time{}
	s.mu.Unlock()
}

// SetDisconnected marks the session as disconnected with an expiry interval in seconds.
func (s *Session) SetDisconnected(t time.Time, expiry uint32) {
	s.mu.Lock()
	s.IsConnected = false
	s.DisconnectedAt = t
	s.ExpiryInterval = expiry
	s.mu.Unlock()
}

// IsExpired checks whether a disconnected session has expired according to its ExpiryInterval.
func (s *Session) IsExpired(now time.Time) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.IsConnected {
		return false
	}
	if s.ExpiryInterval == 0xFFFFFFFF {
		return false
	}
	if s.ExpiryInterval == 0 {
		return true
	}
	if s.DisconnectedAt.IsZero() {
		return false
	}
	return now.Sub(s.DisconnectedAt) >= time.Duration(s.ExpiryInterval)*time.Second
}

// SessionManager manages active client sessions using 64 mutex shards
// to eliminate global lock contention across thousands of concurrent clients.
type SessionManager struct {
	shards [64]*sessionShard
}

type sessionShard struct {
	mu       sync.RWMutex
	sessions map[string]*Session
}

// NewSessionManager creates a 64-way sharded session manager.
func NewSessionManager() *SessionManager {
	sm := &SessionManager{}
	for i := 0; i < 64; i++ {
		sm.shards[i] = &sessionShard{
			sessions: make(map[string]*Session, 256),
		}
	}
	return sm
}

func (sm *SessionManager) getShard(clientID string) *sessionShard {
	h := fnv.New32a()
	h.Write([]byte(clientID))
	return sm.shards[h.Sum32()%64]
}

// GetOrSet retrieves an existing session or registers a new one.
// Returns (session, sessionPresent).
func (sm *SessionManager) GetOrSet(clientID string, cleanSession bool) (*Session, bool) {
	expiry := uint32(0xFFFFFFFF)
	if cleanSession {
		expiry = 0
	}
	return sm.AcquireSession(clientID, cleanSession, !cleanSession, expiry)
}

// AcquireSession retrieves an existing non-expired session (unless cleanStart is true)
// or registers a new session configured with the given persistence and expiry interval.
// Returns (session, sessionPresent).
func (sm *SessionManager) AcquireSession(clientID string, cleanStart bool, willPersist bool, expirySeconds uint32) (*Session, bool) {
	shard := sm.getShard(clientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	now := time.Now()
	existing, exists := shard.sessions[clientID]
	if exists && !cleanStart && !existing.IsExpired(now) {
		existing.mu.Lock()
		existing.CleanSession = !willPersist
		existing.ExpiryInterval = expirySeconds
		existing.LastActiveAt = now
		existing.IsConnected = true
		existing.DisconnectedAt = time.Time{}
		existing.mu.Unlock()
		return existing, true
	}

	newSess := NewSession(clientID, !willPersist)
	newSess.mu.Lock()
	newSess.ExpiryInterval = expirySeconds
	newSess.mu.Unlock()
	shard.sessions[clientID] = newSess
	return newSess, false
}

// RestoreSession reloads a persisted session into the manager (typically at broker startup).
func (sm *SessionManager) RestoreSession(sess *Session) {
	if sess == nil || sess.ClientID == "" {
		return
	}
	sess.mu.Lock()
	if sess.Subscriptions == nil {
		sess.Subscriptions = make(map[string]byte)
	}
	if sess.subOpts == nil {
		sess.subOpts = make(map[string]trie.SubOption)
	}
	if sess.Inflight == nil {
		sess.Inflight = NewInflightQueue(1024)
	}
	if sess.PacketIDs == nil {
		sess.PacketIDs = NewPacketIDAllocator()
	}
	if sess.QoS2Inflight == nil {
		sess.QoS2Inflight = make(map[uint16]*protocol.PublishPacket)
	}
	sess.mu.Unlock()

	shard := sm.getShard(sess.ClientID)
	shard.mu.Lock()
	shard.sessions[sess.ClientID] = sess
	shard.mu.Unlock()
}

// Get retrieves an existing session if present.
func (sm *SessionManager) Get(clientID string) (*Session, bool) {
	shard := sm.getShard(clientID)
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	s, ok := shard.sessions[clientID]
	return s, ok
}

// Delete removes a session (e.g. upon CleanSession disconnect).
func (sm *SessionManager) Delete(clientID string) {
	shard := sm.getShard(clientID)
	shard.mu.Lock()
	delete(shard.sessions, clientID)
	shard.mu.Unlock()
}

// CleanExpiredSessions removes all expired disconnected sessions across all shards
// and returns them so that subscriptions and associated storage state can be cleaned up.
func (sm *SessionManager) CleanExpiredSessions(now time.Time) []*Session {
	var expired []*Session
	for _, shard := range sm.shards {
		shard.mu.Lock()
		for clientID, sess := range shard.sessions {
			if sess.IsExpired(now) {
				delete(shard.sessions, clientID)
				expired = append(expired, sess)
			}
		}
		shard.mu.Unlock()
	}
	return expired
}

// SubscriptionRecord represents an active subscription held by a client.
type SubscriptionRecord struct {
	ClientID string `json:"client_id"`
	Topic    string `json:"topic"`
	QoS      byte   `json:"qos"`
}

// GetAllSubscriptions returns a snapshot of all active subscriptions across all shards.
func (sm *SessionManager) GetAllSubscriptions() []SubscriptionRecord {
	var records []SubscriptionRecord
	for _, shard := range sm.shards {
		shard.mu.RLock()
		for clientID, sess := range shard.sessions {
			sess.mu.RLock()
			for topic, qos := range sess.Subscriptions {
				records = append(records, SubscriptionRecord{
					ClientID: clientID,
					Topic:    topic,
					QoS:      qos,
				})
			}
			sess.mu.RUnlock()
		}
		shard.mu.RUnlock()
	}
	return records
}

// Count returns the total number of registered sessions across all shards.
func (sm *SessionManager) Count() int {
	count := 0
	for _, shard := range sm.shards {
		shard.mu.RLock()
		count += len(shard.sessions)
		shard.mu.RUnlock()
	}
	return count
}
