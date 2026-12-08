package session

import (
	"hash/fnv"
	"sort"
	"sync"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/trie"
)

// MaxPendingOutbound is the bounded capacity of the in-memory pending QoS 1/2 queue on a Session.
const MaxPendingOutbound = 1024

// Session represents the MQTT client state across network disconnects.
type Session struct {
	mu              sync.RWMutex
	ClientID        string
	CleanSession    bool
	Generation      uint64
	Subscriptions   map[string]byte // TopicFilter -> Granted QoS
	subOpts         map[string]trie.SubOption
	Inflight        *InflightQueue
	PacketIDs       *PacketIDAllocator
	QoS2Inflight    map[uint16]*protocol.PublishPacket // Incoming QoS 2 packets awaiting PUBREL
	headPending     []*protocol.PublishPacket          // Front-of-line buffer drained before PendingOutbound
	PendingOutbound []*protocol.PublishPacket
	ConnectedAt     time.Time
	LastActiveAt    time.Time
	DisconnectedAt  time.Time
	ExpiryInterval  uint32
	IsConnected     bool
}

// NewSession creates an active or clean session for a client.
// Maps are allocated lazily on first use to keep idle connection memory minimal.
func NewSession(clientID string, cleanSession bool) *Session {
	now := time.Now()
	return &Session{
		ClientID:     clientID,
		CleanSession: cleanSession,
		Inflight:     NewInflightQueue(1024),
		PacketIDs:    NewPacketIDAllocator(),
		ConnectedAt:  now,
		LastActiveAt: now,
		IsConnected:  true,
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

// TryAddQoS2Incoming records an incoming QoS 2 PUBLISH packet if the session has not
// exceeded limit (when limit > 0). If pid is already tracked, returns (true, true) without
// counting against limit. Otherwise inserts and returns (false, true), or (false, false) if full.
func (s *Session) TryAddQoS2Incoming(pid uint16, p *protocol.PublishPacket, limit int) (isDup bool, allowed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.QoS2Inflight[pid]; exists {
		return true, true
	}
	if limit > 0 && len(s.QoS2Inflight) >= limit {
		return false, false
	}
	if s.QoS2Inflight == nil {
		s.QoS2Inflight = make(map[uint16]*protocol.PublishPacket)
	}
	s.QoS2Inflight[pid] = p
	return false, true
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

// ExportQoS2Inflight returns a sorted snapshot of packet IDs currently awaiting PUBREL.
func (s *Session) ExportQoS2Inflight() []uint16 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.QoS2Inflight) == 0 {
		return nil
	}
	ids := make([]uint16, 0, len(s.QoS2Inflight))
	for pid := range s.QoS2Inflight {
		ids = append(ids, pid)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// RestoreQoS2Inflight restores incoming QoS 2 packet IDs awaiting PUBREL after session recovery.
func (s *Session) RestoreQoS2Inflight(ids []uint16) {
	if len(ids) == 0 {
		return
	}
	s.mu.Lock()
	if s.QoS2Inflight == nil {
		s.QoS2Inflight = make(map[uint16]*protocol.PublishPacket, len(ids))
	}
	for _, pid := range ids {
		if pid == 0 {
			continue
		}
		if _, exists := s.QoS2Inflight[pid]; !exists {
			s.QoS2Inflight[pid] = nil
		}
	}
	s.mu.Unlock()
}

// ExportQoS2Packets returns cloned incoming QoS 2 PUBLISH packets awaiting PUBREL, sorted by PacketID.
func (s *Session) ExportQoS2Packets() []*protocol.PublishPacket {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.QoS2Inflight) == 0 {
		return nil
	}
	ids := make([]uint16, 0, len(s.QoS2Inflight))
	for pid, pkt := range s.QoS2Inflight {
		if pkt != nil {
			ids = append(ids, pid)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]*protocol.PublishPacket, 0, len(ids))
	for _, pid := range ids {
		cp := clonePublishPacket(s.QoS2Inflight[pid])
		cp.PacketID = pid
		out = append(out, cp)
	}
	return out
}

// RestoreQoS2Packets restores incoming QoS 2 PUBLISH packets awaiting PUBREL after session recovery.
func (s *Session) RestoreQoS2Packets(pkts []*protocol.PublishPacket) {
	if len(pkts) == 0 {
		return
	}
	s.mu.Lock()
	if s.QoS2Inflight == nil {
		s.QoS2Inflight = make(map[uint16]*protocol.PublishPacket, len(pkts))
	}
	for _, pkt := range pkts {
		if pkt == nil || pkt.PacketID == 0 {
			continue
		}
		s.QoS2Inflight[pkt.PacketID] = clonePublishPacket(pkt)
	}
	s.mu.Unlock()
}

// EnqueuePending appends a QoS 1/2 packet to the bounded in-memory pending outbound queue.
// Returns false if pkt is nil or the queue has reached MaxPendingOutbound.
func (s *Session) EnqueuePending(pkt *protocol.PublishPacket) bool {
	if pkt == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.headPending)+len(s.PendingOutbound) >= MaxPendingOutbound {
		return false
	}
	s.PendingOutbound = append(s.PendingOutbound, pkt)
	return true
}

// PrependPending places pkts in order at the front of the pending outbound queue
// (ahead of existing headPending and PendingOutbound) so un-sent head messages preserve FIFO order.
func (s *Session) PrependPending(pkts []*protocol.PublishPacket) {
	if len(pkts) == 0 {
		return
	}
	nonNil := make([]*protocol.PublishPacket, 0, len(pkts))
	for _, p := range pkts {
		if p != nil {
			nonNil = append(nonNil, p)
		}
	}
	if len(nonNil) == 0 {
		return
	}
	s.mu.Lock()
	if len(s.headPending) == 0 {
		s.headPending = nonNil
	} else {
		combined := make([]*protocol.PublishPacket, 0, len(nonNil)+len(s.headPending))
		combined = append(combined, nonNil...)
		combined = append(combined, s.headPending...)
		s.headPending = combined
	}
	s.mu.Unlock()
}

// HasPending reports whether there are any packets waiting in headPending or PendingOutbound.
func (s *Session) HasPending() bool {
	s.mu.RLock()
	has := len(s.headPending) > 0 || len(s.PendingOutbound) > 0
	s.mu.RUnlock()
	return has
}

// DequeuePending pops up to limit packets from headPending first, then PendingOutbound,
// and reports whether additional packets remain in the queue.
func (s *Session) DequeuePending(limit int) ([]*protocol.PublishPacket, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	total := len(s.headPending) + len(s.PendingOutbound)
	if total == 0 {
		return nil, false
	}
	if limit <= 0 || limit > total {
		limit = total
	}
	out := make([]*protocol.PublishPacket, 0, limit)

	if hLen := len(s.headPending); hLen > 0 {
		take := limit
		if take > hLen {
			take = hLen
		}
		out = append(out, s.headPending[:take]...)
		rem := hLen - take
		if rem > 0 {
			copy(s.headPending, s.headPending[take:])
			clear(s.headPending[rem:])
			s.headPending = s.headPending[:rem]
		} else {
			clear(s.headPending)
			s.headPending = s.headPending[:0]
		}
		limit -= take
	}

	if limit > 0 && len(s.PendingOutbound) > 0 {
		pLen := len(s.PendingOutbound)
		take := limit
		if take > pLen {
			take = pLen
		}
		out = append(out, s.PendingOutbound[:take]...)
		rem := pLen - take
		if rem > 0 {
			copy(s.PendingOutbound, s.PendingOutbound[take:])
			clear(s.PendingOutbound[rem:])
			s.PendingOutbound = s.PendingOutbound[:rem]
		} else {
			clear(s.PendingOutbound)
			s.PendingOutbound = s.PendingOutbound[:0]
		}
	}

	return out, len(s.headPending)+len(s.PendingOutbound) > 0
}

// AddSubscription updates or records a topic subscription on the session.
func (s *Session) AddSubscription(topic string, qos byte) {
	s.AddSubscriptionOpt(topic, qos, trie.SubOption{})
}

// AddSubscriptionOpt updates or records a topic subscription with full MQTT 5.0 options.
func (s *Session) AddSubscriptionOpt(topic string, qos byte, opt trie.SubOption) {
	s.mu.Lock()
	if s.Subscriptions == nil {
		s.Subscriptions = make(map[string]byte, 2)
	}
	s.Subscriptions[topic] = qos
	if opt != (trie.SubOption{}) {
		if s.subOpts == nil {
			s.subOpts = make(map[string]trie.SubOption, 2)
		}
		s.subOpts[topic] = opt
	} else if s.subOpts != nil {
		delete(s.subOpts, topic)
	}
	s.mu.Unlock()
}

// RemoveSubscription deletes a topic subscription from the session.
func (s *Session) RemoveSubscription(topic string) {
	s.mu.Lock()
	delete(s.Subscriptions, topic)
	delete(s.subOpts, topic)
	s.mu.Unlock()
}

// SubscriptionCount returns the number of active subscriptions in O(1) without cloning the map.
func (s *Session) SubscriptionCount() int {
	s.mu.RLock()
	n := len(s.Subscriptions)
	s.mu.RUnlock()
	return n
}

// IsCleanSession reports whether the session is marked as CleanSession.
func (s *Session) IsCleanSession() bool {
	s.mu.RLock()
	clean := s.CleanSession
	s.mu.RUnlock()
	return clean
}

// GetExpiryAndDisconnect returns the session's ExpiryInterval and DisconnectedAt timestamp atomically.
func (s *Session) GetExpiryAndDisconnect() (uint32, time.Time) {
	s.mu.RLock()
	expiry := s.ExpiryInterval
	disconnectedAt := s.DisconnectedAt
	s.mu.RUnlock()
	return expiry, disconnectedAt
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

// SetGeneration updates the connection generation token for this session.
func (s *Session) SetGeneration(gen uint64) {
	s.mu.Lock()
	s.Generation = gen
	s.mu.Unlock()
}

// GetGeneration returns the current connection generation token for this session.
func (s *Session) GetGeneration() uint64 {
	s.mu.RLock()
	gen := s.Generation
	s.mu.RUnlock()
	return gen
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

// SetDisconnectedIfGen marks the session as disconnected only if its current generation matches gen.
func (s *Session) SetDisconnectedIfGen(gen uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Generation != gen {
		return false
	}
	s.IsConnected = false
	s.DisconnectedAt = time.Now()
	return true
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

// DeleteIfGen removes the session for clientID only if its current generation matches gen.
func (sm *SessionManager) DeleteIfGen(clientID string, gen uint64) bool {
	shard := sm.getShard(clientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	sess, ok := shard.sessions[clientID]
	if !ok || sess == nil {
		return false
	}
	if sess.GetGeneration() != gen {
		return false
	}
	delete(shard.sessions, clientID)
	return true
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
