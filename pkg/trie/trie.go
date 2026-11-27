package trie

import (
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// Subscriber represents a client subscription with its granted QoS and MQTT 5.0 options.
type Subscriber struct {
	ClientID          string
	QoS               byte
	NoLocal           bool  // MQTT 5.0: If true, publisher will not receive messages published by itself
	RetainAsPublished bool  // MQTT 5.0: Forward message with original Retain flag
	RetainHandling    byte  // MQTT 5.0: 0, 1, or 2
	SubscriptionID    int   // MQTT 5.0: Subscription Identifier associated with this filter
	MatchedSubIDs     []int // MQTT 5.0: All non-zero Subscription Identifiers matched across overlapping filters
}

// SubOption configures MQTT 5.0 specific subscription flags.
type SubOption struct {
	NoLocal           bool
	RetainAsPublished bool
	RetainHandling    byte
	SubscriptionID    int
}

// Node represents a node in the Topic Tree.
type Node struct {
	tokenID          uint32
	hasWildcardChild bool
	subscribers      map[string]Subscriber            // clientID -> Subscriber
	sharedSubs       map[string]map[string]Subscriber // group -> (clientID -> Subscriber)
	children         map[uint32]*Node
}

func newNode(tokenID uint32) *Node {
	return &Node{
		tokenID:     tokenID,
		subscribers: make(map[string]Subscriber),
		sharedSubs:  make(map[string]map[string]Subscriber),
		children:    make(map[uint32]*Node),
	}
}

// TopicTree implements a high-performance, wildcard-aware MQTT topic matching trie,
// with full support for MQTT 5.0 Shared Subscriptions ($share/{group}/{topic}) and Subscription Options.
type TopicTree struct {
	mu                sync.RWMutex
	root              *Node
	dict              *TokenDictionary
	sharedGroupCounts map[string]int
	sharedCursors     sync.Map // groupName -> *uint32
}

// NewTopicTree creates a new topic tree backed by a token dictionary.
func NewTopicTree(dict *TokenDictionary) *TopicTree {
	if dict == nil {
		dict = DefaultTokenDict
	}
	return &TopicTree{
		root:              newNode(TokenRoot),
		dict:              dict,
		sharedGroupCounts: make(map[string]int),
	}
}

// ParseSharedTopic checks if a topic filter is an MQTT shared subscription ($share/group/topic).
func ParseSharedTopic(topic string) (group string, actualTopic string, isShared bool) {
	if strings.HasPrefix(topic, "$share/") {
		parts := strings.SplitN(topic[7:], "/", 2)
		if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
			return parts[0], parts[1], true
		}
	}
	return "", topic, false
}

// Subscribe adds a subscription for a given client, QoS, and optional MQTT 5.0 subscription flags.
func (t *TopicTree) Subscribe(topic string, clientID string, qos byte, opts ...SubOption) {
	group, actualTopic, isShared := ParseSharedTopic(topic)
	tokens := t.tokenize(actualTopic, true)
	if len(tokens) == 0 {
		return
	}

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

	t.mu.Lock()
	defer t.mu.Unlock()

	curr := t.root
	for _, tokID := range tokens {
		if tokID == TokenPlus || tokID == TokenHash {
			curr.hasWildcardChild = true
		}
		child, exists := curr.children[tokID]
		if !exists {
			child = newNode(tokID)
			curr.children[tokID] = child
		}
		curr = child
	}

	if isShared {
		gMap, exists := curr.sharedSubs[group]
		if !exists {
			gMap = make(map[string]Subscriber)
			curr.sharedSubs[group] = gMap
		}
		if _, already := gMap[clientID]; !already {
			t.sharedGroupCounts[group]++
		}
		gMap[clientID] = subObj
	} else {
		curr.subscribers[clientID] = subObj
	}
}

// Unsubscribe removes a client's subscription for a given topic.
func (t *TopicTree) Unsubscribe(topic string, clientID string) bool {
	group, actualTopic, isShared := ParseSharedTopic(topic)
	tokens := t.tokenize(actualTopic, false)
	if len(tokens) == 0 {
		return false
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	return t.remove(t.root, tokens, 0, clientID, isShared, group)
}

func (t *TopicTree) remove(curr *Node, tokens []uint32, depth int, clientID string, isShared bool, group string) bool {
	if depth == len(tokens) {
		if isShared {
			if gMap, exists := curr.sharedSubs[group]; exists {
				if _, had := gMap[clientID]; had {
					delete(gMap, clientID)
					if t.sharedGroupCounts[group] <= 1 {
						delete(t.sharedGroupCounts, group)
						t.sharedCursors.Delete(group)
					} else {
						t.sharedGroupCounts[group]--
					}
				}
				if len(gMap) == 0 {
					delete(curr.sharedSubs, group)
				}
			}
		} else {
			delete(curr.subscribers, clientID)
		}
		return len(curr.subscribers) == 0 && len(curr.sharedSubs) == 0 && len(curr.children) == 0
	}

	tokID := tokens[depth]
	child, exists := curr.children[tokID]
	if !exists {
		return false
	}

	shouldPrune := t.remove(child, tokens, depth+1, clientID, isShared, group)
	if shouldPrune {
		delete(curr.children, tokID)
		curr.hasWildcardChild = false
		for k := range curr.children {
			if k == TokenPlus || k == TokenHash {
				curr.hasWildcardChild = true
				break
			}
		}
	}
	return len(curr.subscribers) == 0 && len(curr.sharedSubs) == 0 && len(curr.children) == 0
}

// Match finds all clients matching the published topic and returns their highest QoS and options.
// For Shared Subscriptions ($share/group/topic), it balances the load across group members via Round-Robin.
func (t *TopicTree) Match(topic string) []Subscriber {
	return t.MatchWithFilter(topic, nil)
}

// MatchWithFilter finds all clients matching the published topic, filtering shared-subscription
// round-robin selection to online clients when isOnline is provided.
func (t *TopicTree) MatchWithFilter(topic string, isOnline func(clientID string) bool) []Subscriber {
	tokens := t.tokenize(topic, false)
	if len(tokens) == 0 {
		return nil
	}

	t.mu.RLock()
	regularMap := make(map[string]Subscriber)
	sharedMap := make(map[string][]Subscriber)

	isDollar := strings.HasPrefix(topic, "$")
	t.matchRecursive(t.root, tokens, 0, regularMap, sharedMap, isDollar)
	t.mu.RUnlock()

	if len(regularMap) == 0 && len(sharedMap) == 0 {
		return nil
	}

	for group, members := range sharedMap {
		if len(members) == 0 {
			continue
		}
		deduped := deduplicateSharedMembers(members)
		selected := t.selectSharedMember(group, deduped, isOnline)
		if existing, ok := regularMap[selected.ClientID]; ok {
			regularMap[selected.ClientID] = mergeSubscriber(existing, selected)
		} else {
			regularMap[selected.ClientID] = selected
		}
	}

	subscribers := make([]Subscriber, 0, len(regularMap))
	for _, sub := range regularMap {
		subscribers = append(subscribers, sub)
	}

	return subscribers
}

func deduplicateSharedMembers(members []Subscriber) []Subscriber {
	if len(members) <= 1 {
		return members
	}
	byClient := make(map[string]Subscriber, len(members))
	for _, m := range members {
		if existing, ok := byClient[m.ClientID]; ok {
			byClient[m.ClientID] = mergeSubscriber(existing, m)
		} else {
			byClient[m.ClientID] = m
		}
	}
	out := make([]Subscriber, 0, len(byClient))
	for _, m := range byClient {
		out = append(out, m)
	}
	return out
}

func mergeSubscriber(dst, src Subscriber) Subscriber {
	if src.QoS > dst.QoS {
		dst.QoS = src.QoS
	}
	dst.RetainAsPublished = dst.RetainAsPublished || src.RetainAsPublished
	dst.NoLocal = dst.NoLocal && src.NoLocal
	if dst.SubscriptionID == 0 && src.SubscriptionID > 0 {
		dst.SubscriptionID = src.SubscriptionID
	}
	dst.MatchedSubIDs = collectSubIDs(dst, src)
	return dst
}

func collectSubIDs(a, b Subscriber) []int {
	var ids []int
	appendUnique := func(id int) {
		if id <= 0 {
			return
		}
		for _, existing := range ids {
			if existing == id {
				return
			}
		}
		ids = append(ids, id)
	}
	appendFrom := func(s Subscriber) {
		if len(s.MatchedSubIDs) > 0 {
			for _, id := range s.MatchedSubIDs {
				appendUnique(id)
			}
		} else if s.SubscriptionID > 0 {
			appendUnique(s.SubscriptionID)
		}
	}
	appendFrom(a)
	appendFrom(b)
	return ids
}

func (t *TopicTree) selectSharedMember(group string, members []Subscriber, isOnline func(clientID string) bool) Subscriber {
	if isOnline != nil {
		online := make([]Subscriber, 0, len(members))
		for _, m := range members {
			if isOnline(m.ClientID) {
				online = append(online, m)
			}
		}
		if len(online) > 0 {
			members = online
		}
	}

	if len(members) == 1 {
		return members[0]
	}

	var cursorPtr *uint32
	val, ok := t.sharedCursors.Load(group)
	if !ok {
		var c uint32
		actual, _ := t.sharedCursors.LoadOrStore(group, &c)
		cursorPtr = actual.(*uint32)
	} else {
		cursorPtr = val.(*uint32)
	}

	sort.Slice(members, func(i, j int) bool {
		return members[i].ClientID < members[j].ClientID
	})

	idx := int(atomic.AddUint32(cursorPtr, 1) % uint32(len(members)))
	return members[idx]
}

func (t *TopicTree) matchRecursive(curr *Node, tokens []uint32, depth int, regular map[string]Subscriber, shared map[string][]Subscriber, isDollar bool) {
	// MQTT spec 4.7.2: Topics starting with '$' cannot be matched by wildcards (# or +) at the first level
	skipWildcardAtRoot := depth == 0 && isDollar

	// 1. Multi-level wildcard '#' matches everything from this level onward
	if curr.hasWildcardChild && !skipWildcardAtRoot {
		if hashNode, exists := curr.children[TokenHash]; exists {
			for cid, sub := range hashNode.subscribers {
				if oldSub, ok := regular[cid]; ok {
					regular[cid] = mergeSubscriber(oldSub, sub)
				} else {
					regular[cid] = sub
				}
			}
			for grp, gMap := range hashNode.sharedSubs {
				for _, sub := range gMap {
					shared[grp] = append(shared[grp], sub)
				}
			}
		}
	}

	// If we've consumed all topic tokens, collect subscribers on this node
	if depth == len(tokens) {
		for cid, sub := range curr.subscribers {
			if oldSub, ok := regular[cid]; ok {
				regular[cid] = mergeSubscriber(oldSub, sub)
			} else {
				regular[cid] = sub
			}
		}
		for grp, gMap := range curr.sharedSubs {
			for _, sub := range gMap {
				shared[grp] = append(shared[grp], sub)
			}
		}
		return
	}

	currTok := tokens[depth]

	// 2. Exact child match
	if child, exists := curr.children[currTok]; exists {
		t.matchRecursive(child, tokens, depth+1, regular, shared, isDollar)
	}

	// 3. Single-level wildcard '+' child match
	if curr.hasWildcardChild && !skipWildcardAtRoot {
		if plusNode, exists := curr.children[TokenPlus]; exists {
			t.matchRecursive(plusNode, tokens, depth+1, regular, shared, isDollar)
		}
	}
}

// tokenize splits topic strings by '/' and maps each segment to a uint32 TokenID.
func (t *TopicTree) tokenize(topic string, register bool) []uint32 {
	if topic == "" {
		return nil
	}

	parts := strings.Split(topic, "/")
	tokenIDs := make([]uint32, len(parts))

	for i, part := range parts {
		if register {
			tokenIDs[i] = t.dict.GetOrIntern(part)
		} else {
			id, ok := t.dict.LookupID(part)
			if !ok {
				tokenIDs[i] = 0xFFFFFFFF
			} else {
				tokenIDs[i] = id
			}
		}
	}
	return tokenIDs
}

// TopicFilterMatches checks if an MQTT topic filter (including + and #) matches a given topic name.
func TopicFilterMatches(filter, topic string) bool {
	_, filter, _ = ParseSharedTopic(filter)
	if filter == topic {
		return true
	}
	fParts := strings.Split(filter, "/")
	tParts := strings.Split(topic, "/")

	// MQTT spec: topics starting with '$' cannot be matched by wildcards at the first level
	if len(tParts) > 0 && strings.HasPrefix(tParts[0], "$") {
		if len(fParts) > 0 && (fParts[0] == "+" || fParts[0] == "#") {
			return false
		}
	}

	for i := 0; i < len(fParts); i++ {
		if fParts[i] == "#" {
			return i == len(fParts)-1
		}
		if i >= len(tParts) {
			return false
		}
		if fParts[i] != "+" && fParts[i] != tParts[i] {
			return false
		}
	}
	return len(fParts) == len(tParts)
}
