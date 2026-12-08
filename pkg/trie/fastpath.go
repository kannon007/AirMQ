package trie

import (
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"
)

const exactShardCount = 64

type exactShard struct {
	mu    sync.Mutex
	subs  map[string]map[string]Subscriber
	cache atomic.Pointer[map[string][]Subscriber]
	_     [40]byte // pad to 128 bytes (2x 64B cache lines) to prevent cross-core false sharing
}

// Router combines a lock-free COW TopicTree with a 64-way sharded, cache-line-padded
// lock-free exact-match fast path. Both exact and wildcard matches perform zero locks
// and zero heap allocations via MatchInto.
type Router struct {
	tree       *TopicTree
	shards     [exactShardCount]exactShard
	wildMu     sync.Mutex
	wildSubs   map[string]map[string]struct{}
	hasWildSub atomic.Bool
}

// NewRouter creates a combined sharded fast-path router and lock-free COW wildcard trie.
func NewRouter() *Router {
	r := &Router{
		tree:     NewTopicTree(),
		wildSubs: make(map[string]map[string]struct{}),
	}
	for i := range r.shards {
		r.shards[i].subs = make(map[string]map[string]Subscriber)
		empty := make(map[string][]Subscriber)
		r.shards[i].cache.Store(&empty)
	}
	return r
}

func hashTopic(s string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

func (s *exactShard) rebuildLocked() {
	next := make(map[string][]Subscriber, len(s.subs))
	for topic, clients := range s.subs {
		if len(clients) == 0 {
			continue
		}
		list := make([]Subscriber, 0, len(clients))
		for _, sub := range clients {
			list = append(list, sub)
		}
		next[topic] = list
	}
	s.cache.Store(&next)
}

// Subscribe registers a subscription into both the COW TopicTree and (if exact) its exact shard.
func (r *Router) Subscribe(topic, clientID string, qos byte, opts ...SubOption) {
	isWildcard := stringsContainsWildcard(topic)

	var opt SubOption
	if len(opts) > 0 {
		opt = opts[0]
	}
	var matchedSubIDs []int
	if opt.SubscriptionID > 0 {
		matchedSubIDs = []int{opt.SubscriptionID}
	}
	subObj := Subscriber{
		ClientID:          clientID,
		QoS:               qos,
		NoLocal:           opt.NoLocal,
		RetainAsPublished: opt.RetainAsPublished,
		RetainHandling:    opt.RetainHandling,
		SubscriptionID:    opt.SubscriptionID,
		MatchedSubIDs:     matchedSubIDs,
	}

	// Update COW tree first so readers switching from fast-path to tree always see the subscription
	r.tree.Subscribe(topic, clientID, qos, opts...)

	if isWildcard {
		r.wildMu.Lock()
		clients, exists := r.wildSubs[topic]
		if !exists {
			clients = make(map[string]struct{})
			r.wildSubs[topic] = clients
		}
		clients[clientID] = struct{}{}
		r.hasWildSub.Store(true)
		r.wildMu.Unlock()
		return
	}

	sh := &r.shards[hashTopic(topic)&(exactShardCount-1)]
	sh.mu.Lock()
	subMap, exists := sh.subs[topic]
	if !exists {
		subMap = make(map[string]Subscriber)
		sh.subs[topic] = subMap
	}
	subMap[clientID] = subObj
	sh.rebuildLocked()
	sh.mu.Unlock()
}

// Unsubscribe removes a subscription from both exact shard cache and COW topic tree.
func (r *Router) Unsubscribe(topic, clientID string) {
	r.tree.Unsubscribe(topic, clientID)

	if stringsContainsWildcard(topic) {
		r.wildMu.Lock()
		if clients, exists := r.wildSubs[topic]; exists {
			delete(clients, clientID)
			if len(clients) == 0 {
				delete(r.wildSubs, topic)
			}
		}
		r.hasWildSub.Store(len(r.wildSubs) > 0)
		r.wildMu.Unlock()
		return
	}

	sh := &r.shards[hashTopic(topic)&(exactShardCount-1)]
	sh.mu.Lock()
	if subMap, exists := sh.subs[topic]; exists {
		delete(subMap, clientID)
		if len(subMap) == 0 {
			delete(sh.subs, topic)
		}
		sh.rebuildLocked()
	}
	sh.mu.Unlock()
}

// Match finds all matching subscribers for topic.
func (r *Router) Match(topic string) []Subscriber {
	return r.MatchWithFilter(topic, nil)
}

// MatchWithFilter finds all matching subscribers, filtering shared-subscription
// round-robin selection to online clients when isOnline is provided.
func (r *Router) MatchWithFilter(topic string, isOnline func(clientID string) bool) []Subscriber {
	if !r.hasWildSub.Load() {
		sh := &r.shards[hashTopic(topic)&(exactShardCount-1)]
		if cache := sh.cache.Load(); cache != nil {
			return (*cache)[topic]
		}
		return nil
	}
	return r.tree.MatchWithFilter(topic, isOnline)
}

// MatchInto appends all matching subscribers into dst with zero locks and zero heap allocations
// across both exact fast-path and wildcard COW tree paths.
func (r *Router) MatchInto(topic string, dst []Subscriber, isOnline func(clientID string) bool) []Subscriber {
	if !r.hasWildSub.Load() {
		sh := &r.shards[hashTopic(topic)&(exactShardCount-1)]
		if cache := sh.cache.Load(); cache != nil {
			if subs := (*cache)[topic]; len(subs) > 0 {
				return append(dst, subs...)
			}
		}
		return dst
	}
	return r.tree.MatchInto(topic, dst, isOnline)
}

// MatchBytes finds matching subscribers for a raw []byte topic with zero string allocation.
func (r *Router) MatchBytes(topicBytes []byte) []Subscriber {
	if len(topicBytes) == 0 {
		return nil
	}
	return r.Match(unsafe.String(unsafe.SliceData(topicBytes), len(topicBytes)))
}

func stringsContainsWildcard(s string) bool {
	if strings.HasPrefix(s, "$share/") {
		return true
	}
	for i := 0; i < len(s); i++ {
		if s[i] == '+' || s[i] == '#' {
			return true
		}
	}
	return false
}
