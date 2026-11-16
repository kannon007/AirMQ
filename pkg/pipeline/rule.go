package pipeline

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Bridge represents a unified external MQ connection resource (e.g. Kafka, Redpanda, NATS).
type Bridge struct {
	ID      string         `json:"id"`      // Unique ID, e.g. "bridge_kafka_default"
	Name    string         `json:"name"`    // Friendly display name
	Type    string         `json:"type"`    // Driver type: "kafka", "redpanda", "nats", "stdout", "mock"
	Servers []string       `json:"servers"` // Target broker addresses: ["127.0.0.1:9092"]
	Config  map[string]any `json:"config"`  // Driver specific configurations
}

// BridgeStatus represents runtime connectivity and metrics for a Bridge.
type BridgeStatus struct {
	Bridge
	Status         string `json:"status"`          // "connected", "disconnected"
	CircuitBreaker string `json:"circuit_breaker"` // "closed", "open", "half-open"
	DeliveredTotal uint64 `json:"delivered_total"`
	PendingTotal   int    `json:"pending_total"`
	DroppedTotal   uint64 `json:"dropped_total"`
	LatencyMs      int64  `json:"latency_ms"`
}

// RuleAction defines the downstream bridge and routing target for a rule.
type RuleAction struct {
	BridgeID    string `json:"bridge_id"`    // Reference to a configured Bridge.ID
	TargetTopic string `json:"target_topic"` // Destination topic (e.g. "mqtt_events" or "${topic}")
	KeyStrategy string `json:"key_strategy"` // Partition key: "client_id", "topic", "none"
}

// Rule defines an MQTT forwarding rule with topic filtering and target actions.
type Rule struct {
	ID            string       `json:"id"`             // Unique rule ID (e.g. "rule_default")
	Name          string       `json:"name"`           // Friendly display name
	Description   string       `json:"description"`    // Purpose or notes for operators
	Enabled       bool         `json:"enabled"`        // Whether forwarding is active
	TopicFilters  []string     `json:"topic_filters"`  // Which MQTT topics to match (e.g. ["telemetry/#"])
	PayloadFormat string       `json:"payload_format"` // "raw", "json", or "json_envelope"
	Actions       []RuleAction `json:"actions"`        // Target actions forwarding to bridges
}

// RuleStatus represents runtime statistics for a rule.
type RuleStatus struct {
	Rule
	Connected      bool   `json:"connected"`
	CircuitBreaker string `json:"circuit_breaker"`
	TotalMatched   uint64 `json:"total_matched"`
	TotalDelivered uint64 `json:"total_delivered"`
	QueuePending   int    `json:"queue_pending"`
	TotalDropped   uint64 `json:"total_dropped"`
}

// RulePingResult is the latency and status result of a connectivity probe.
type RulePingResult struct {
	Success   bool   `json:"success"`
	LatencyMs int64  `json:"latency_ms"`
	Target    string `json:"target"`
	Message   string `json:"message"`
}

// CompiledRule encapsulates pre-computed lookup structures and atomic counters for zero-allocation matching.
type CompiledRule struct {
	Rule      Rule
	allMatch  bool
	exactMap  map[string]struct{}
	prefixes  []string
	patterns  []string
	matched   atomic.Uint64
	delivered atomic.Uint64
	dropped   atomic.Uint64
}

func compileRule(r Rule) *CompiledRule {
	cr := &CompiledRule{
		Rule:     r,
		exactMap: make(map[string]struct{}),
	}

	filters := r.TopicFilters
	if len(filters) == 0 {
		cr.allMatch = true
		return cr
	}

	for _, f := range filters {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		if f == "#" {
			cr.allMatch = true
		} else if strings.HasSuffix(f, "/#") && !strings.Contains(f, "+") {
			prefix := strings.TrimSuffix(f, "/#")
			cr.prefixes = append(cr.prefixes, prefix)
		} else if strings.Contains(f, "+") || strings.Contains(f, "#") {
			cr.patterns = append(cr.patterns, f)
		} else {
			cr.exactMap[f] = struct{}{}
		}
	}

	return cr
}

// Matches tests if the given MQTT topic matches this rule with zero allocations.
func (cr *CompiledRule) Matches(topic string) bool {
	if !cr.Rule.Enabled {
		return false
	}
	if cr.allMatch && (len(topic) == 0 || topic[0] != '$') {
		return true
	}
	if _, ok := cr.exactMap[topic]; ok {
		return true
	}
	for _, pfx := range cr.prefixes {
		if topic == pfx {
			return true
		}
		if strings.HasPrefix(topic, pfx) && len(topic) > len(pfx) && topic[len(pfx)] == '/' {
			return true
		}
	}
	for _, pat := range cr.patterns {
		if MatchTopicFilter(pat, topic) {
			return true
		}
	}
	return false
}

func formatActionTarget(targetTopicTpl, topic string) string {
	if targetTopicTpl == "" || targetTopicTpl == "${topic}" {
		return strings.ReplaceAll(topic, "/", ".")
	}
	if strings.Contains(targetTopicTpl, "${topic}") {
		return strings.ReplaceAll(targetTopicTpl, "${topic}", strings.ReplaceAll(topic, "/", "."))
	}
	return targetTopicTpl
}

func resolveActionKey(keyStrategy, clientID, topic string) []byte {
	switch keyStrategy {
	case "client_id":
		return StringToBytes(clientID)
	case "topic":
		return StringToBytes(topic)
	default:
		return nil
	}
}

func formatEnvelopeJSON(clientID, topic string, payload []byte, qos byte) []byte {
	env := struct {
		ClientID  string `json:"client_id"`
		Topic     string `json:"topic"`
		QoS       byte   `json:"qos"`
		Payload   string `json:"payload"`
		Timestamp int64  `json:"timestamp"`
	}{
		ClientID:  clientID,
		Topic:     topic,
		QoS:       qos,
		Payload:   BytesToString(payload),
		Timestamp: time.Now().UnixMilli(),
	}
	buf, err := json.Marshal(env)
	if err != nil {
		return payload
	}
	return buf
}

// Format transforms MQTT metadata into target destination values using the rule's primary action.
func (cr *CompiledRule) Format(clientID, topic string, payload []byte, qos byte) (targetTopic string, key []byte, value []byte) {
	var targetTopicTpl, keyStrategy string
	if len(cr.Rule.Actions) > 0 {
		targetTopicTpl = cr.Rule.Actions[0].TargetTopic
		keyStrategy = cr.Rule.Actions[0].KeyStrategy
	}
	targetTopic = formatActionTarget(targetTopicTpl, topic)
	key = resolveActionKey(keyStrategy, clientID, topic)
	if cr.Rule.PayloadFormat == "json" || cr.Rule.PayloadFormat == "json_envelope" {
		value = formatEnvelopeJSON(clientID, topic, payload, qos)
	} else {
		value = payload
	}
	return targetTopic, key, value
}

// CompiledRuleSet is an immutable snapshot of precompiled rules for lock-free read access.
type CompiledRuleSet struct {
	rules []*CompiledRule
}

type dataIntegrationPersist struct {
	Bridges []Bridge `json:"bridges"`
	Rules   []Rule   `json:"rules"`
}

// legacyRulePersist handles migration of older rules.json formats on disk load.
type legacyRulePersist struct {
	ID            string         `json:"id"`
	Name          string         `json:"name"`
	Description   string         `json:"description"`
	Enabled       bool           `json:"enabled"`
	TopicFilters  []string       `json:"topic_filters"`
	PayloadFormat string         `json:"payload_format"`
	Actions       []RuleAction   `json:"actions"`
	TargetTopic   string         `json:"target_topic,omitempty"`
	KeyStrategy   string         `json:"key_strategy,omitempty"`
	SinkType      string         `json:"sink_type,omitempty"`
	SinkConfig    map[string]any `json:"sink_config,omitempty"`
}

func (lr legacyRulePersist) toRule() Rule {
	r := Rule{
		ID:            lr.ID,
		Name:          lr.Name,
		Description:   lr.Description,
		Enabled:       lr.Enabled,
		TopicFilters:  lr.TopicFilters,
		PayloadFormat: lr.PayloadFormat,
		Actions:       lr.Actions,
	}
	if len(r.Actions) == 0 && (lr.TargetTopic != "" || lr.KeyStrategy != "" || lr.SinkType != "") {
		bridgeID := "bridge_kafka_default"
		switch lr.SinkType {
		case "nats":
			bridgeID = "bridge_nats_default"
		case "redpanda":
			bridgeID = "bridge_redpanda_default"
		}
		r.Actions = []RuleAction{
			{
				BridgeID:    bridgeID,
				TargetTopic: lr.TargetTopic,
				KeyStrategy: lr.KeyStrategy,
			},
		}
	}
	return r
}

// RuleEngine coordinates topic matching, message formatting, and bridge associations.
type RuleEngine struct {
	mu          sync.RWMutex
	saveMu      sync.Mutex
	bridges     []Bridge
	rules       []Rule
	compiled    atomic.Pointer[CompiledRuleSet]
	hasEnabled  atomic.Bool
	persistFile string
	seq         atomic.Uint64
	idSeq       atomic.Uint64
}

// NewRuleEngine initializes the rule engine with optional persistence.
func NewRuleEngine(persistFile string, defaultRule *Rule) *RuleEngine {
	re := &RuleEngine{
		persistFile: persistFile,
	}

	loaded := false
	shouldCreateDefaults := persistFile == ""

	if persistFile != "" {
		data, err := os.ReadFile(persistFile)
		if err != nil {
			if os.IsNotExist(err) {
				shouldCreateDefaults = true
			} else {
				log.Printf("[RuleEngine] Failed to read %s: %v", persistFile, err)
			}
		} else {
			type rawPersist struct {
				Bridges *[]Bridge            `json:"bridges"`
				Rules   *[]legacyRulePersist `json:"rules"`
			}
			var raw rawPersist
			if err := json.Unmarshal(data, &raw); err == nil && (raw.Bridges != nil || raw.Rules != nil) {
				if raw.Bridges != nil {
					re.bridges = *raw.Bridges
				} else {
					re.bridges = []Bridge{}
				}
				if raw.Rules != nil {
					re.rules = make([]Rule, 0, len(*raw.Rules))
					for _, lr := range *raw.Rules {
						re.rules = append(re.rules, lr.toRule())
					}
				} else {
					re.rules = []Rule{}
				}
				loaded = true
			} else {
				// Fallback: try legacy array of rules
				var rList []legacyRulePersist
				if err := json.Unmarshal(data, &rList); err == nil {
					re.rules = make([]Rule, 0, len(rList))
					for _, lr := range rList {
						re.rules = append(re.rules, lr.toRule())
					}
					re.bridges = []Bridge{DefaultBridge(), DefaultRedpandaBridge(), DefaultNATSBridge()}
					loaded = true
				} else {
					log.Printf("[RuleEngine] Failed to parse %s: %v", persistFile, err)
				}
			}
		}
	}

	if !loaded {
		re.bridges = []Bridge{DefaultBridge(), DefaultRedpandaBridge(), DefaultNATSBridge()}
		if defaultRule != nil {
			re.rules = []Rule{*defaultRule}
		} else {
			re.rules = []Rule{DefaultRule()}
		}
		if shouldCreateDefaults && persistFile != "" {
			re.saveToDisk()
		}
	}

	re.recompile()
	return re
}

// DefaultBridge returns standard Kafka bridge config.
func DefaultBridge() Bridge {
	return Bridge{
		ID:      "bridge_kafka_default",
		Name:    "Kafka 默认集群",
		Type:    "kafka",
		Servers: []string{"127.0.0.1:9092"},
		Config: map[string]any{
			"topic": "mqtt_events",
		},
	}
}

// DefaultRedpandaBridge returns standard Redpanda bridge config.
func DefaultRedpandaBridge() Bridge {
	return Bridge{
		ID:      "bridge_redpanda_default",
		Name:    "Redpanda 极速集群",
		Type:    "redpanda",
		Servers: []string{"127.0.0.1:9092"},
		Config: map[string]any{
			"topic": "mqtt_events",
		},
	}
}

// DefaultNATSBridge returns standard NATS JetStream bridge config.
func DefaultNATSBridge() Bridge {
	return Bridge{
		ID:      "bridge_nats_default",
		Name:    "NATS JetStream 消息流",
		Type:    "nats",
		Servers: []string{"127.0.0.1:4222"},
		Config: map[string]any{
			"subject": "mqtt_telemetry",
			"stream":  "MQTT_STREAM",
		},
	}
}

// DefaultRule returns a preconfigured out-of-the-box rule forwarding to DefaultBridge.
func DefaultRule() Rule {
	return Rule{
		ID:            "rule_default",
		Name:          "默认全量消息流转",
		Description:   "将所有设备与客户端上报的消息流转至默认 Kafka 集群",
		Enabled:       true,
		TopicFilters:  []string{"#"},
		PayloadFormat: "raw",
		Actions: []RuleAction{
			{
				BridgeID:    "bridge_kafka_default",
				TargetTopic: "mqtt_events",
				KeyStrategy: "client_id",
			},
		},
	}
}

func (re *RuleEngine) recompile() {
	re.mu.RLock()
	rulesCopy := make([]Rule, len(re.rules))
	copy(rulesCopy, re.rules)
	re.mu.RUnlock()

	oldSet := re.compiled.Load()
	oldByID := make(map[string]*CompiledRule)
	if oldSet != nil {
		for _, oldCR := range oldSet.rules {
			oldByID[oldCR.Rule.ID] = oldCR
		}
	}

	compiled := make([]*CompiledRule, 0, len(rulesCopy))
	anyEnabled := false
	for _, r := range rulesCopy {
		if r.Enabled {
			anyEnabled = true
		}
		cr := compileRule(r)
		if oldCR, ok := oldByID[r.ID]; ok {
			cr.matched.Store(oldCR.matched.Load())
			cr.delivered.Store(oldCR.delivered.Load())
			cr.dropped.Store(oldCR.dropped.Load())
		}
		compiled = append(compiled, cr)
	}

	set := &CompiledRuleSet{rules: compiled}
	re.compiled.Store(set)
	re.hasEnabled.Store(anyEnabled)
}

// RecordDelivered increments the per-rule delivered counter atomically.
func (re *RuleEngine) RecordDelivered(ruleID string, n uint64) {
	if ruleID == "" || n == 0 {
		return
	}
	set := re.compiled.Load()
	if set == nil {
		return
	}
	for _, cr := range set.rules {
		if cr.Rule.ID == ruleID {
			cr.delivered.Add(n)
			return
		}
	}
}

// RecordDropped increments the per-rule dropped counter atomically.
func (re *RuleEngine) RecordDropped(ruleID string, n uint64) {
	if ruleID == "" || n == 0 {
		return
	}
	set := re.compiled.Load()
	if set == nil {
		return
	}
	for _, cr := range set.rules {
		if cr.Rule.ID == ruleID {
			cr.dropped.Add(n)
			return
		}
	}
}

// GetRuleCounters returns the matched, delivered, and dropped counters for a rule.
func (re *RuleEngine) GetRuleCounters(ruleID string) (matched, delivered, dropped uint64) {
	set := re.compiled.Load()
	if set == nil {
		return 0, 0, 0
	}
	for _, cr := range set.rules {
		if cr.Rule.ID == ruleID {
			return cr.matched.Load(), cr.delivered.Load(), cr.dropped.Load()
		}
	}
	return 0, 0, 0
}

// Evaluate performs zero-allocation rule matching and emits a Record per action across all matching rules.
func (re *RuleEngine) Evaluate(clientID, topic string, payload []byte, qos byte) []*Record {
	if !re.hasEnabled.Load() {
		return nil
	}

	set := re.compiled.Load()
	if set == nil || len(set.rules) == 0 {
		return nil
	}

	var records []*Record
	for _, cr := range set.rules {
		if !cr.Matches(topic) {
			continue
		}
		if len(cr.Rule.Actions) == 0 {
			continue
		}

		cr.matched.Add(1)

		var formattedVal []byte
		if cr.Rule.PayloadFormat == "json" || cr.Rule.PayloadFormat == "json_envelope" {
			formattedVal = formatEnvelopeJSON(clientID, topic, payload, qos)
		} else {
			formattedVal = payload
		}

		now := time.Now()
		for _, action := range cr.Rule.Actions {
			rec := AcquireRecord()
			rec.ID = re.seq.Add(1)
			rec.RuleID = cr.Rule.ID
			rec.BridgeID = action.BridgeID
			rec.Topic = topic
			rec.Target = formatActionTarget(action.TargetTopic, topic)
			keyBytes := resolveActionKey(action.KeyStrategy, clientID, topic)
			if len(keyBytes) > 0 {
				rec.Key = append(rec.Key[:0], keyBytes...)
			}
			rec.Value = append(rec.Value[:0], formattedVal...)
			rec.Timestamp = now
			rec.QoS = qos
			records = append(records, rec)
		}
	}

	return records
}

// GetBridges returns a snapshot of all configured bridges.
func (re *RuleEngine) GetBridges() []Bridge {
	re.mu.RLock()
	defer re.mu.RUnlock()
	res := make([]Bridge, len(re.bridges))
	copy(res, re.bridges)
	return res
}

// GetBridge finds a bridge by ID.
func (re *RuleEngine) GetBridge(id string) (*Bridge, error) {
	re.mu.RLock()
	defer re.mu.RUnlock()
	for _, b := range re.bridges {
		if b.ID == id {
			copyB := b
			return &copyB, nil
		}
	}
	return nil, fmt.Errorf("bridge %q not found", id)
}

// UpdateBridge updates or inserts a bridge.
func (re *RuleEngine) UpdateBridge(b Bridge) error {
	if b.Type == "" {
		b.Type = "kafka"
	}
	if b.ID == "" {
		b.ID = fmt.Sprintf("bridge_%s_%d_%d", b.Type, time.Now().UnixNano(), re.idSeq.Add(1))
	}
	if b.Name == "" {
		b.Name = b.ID
	}

	re.mu.Lock()
	found := false
	for i, existing := range re.bridges {
		if existing.ID == b.ID {
			re.bridges[i] = b
			found = true
			break
		}
	}
	if !found {
		re.bridges = append(re.bridges, b)
	}
	re.mu.Unlock()

	re.saveToDisk()
	return nil
}

// DeleteBridge removes a bridge by ID without holding re.mu across disk persistence.
func (re *RuleEngine) DeleteBridge(id string) error {
	re.mu.Lock()
	idx := -1
	for i, b := range re.bridges {
		if b.ID == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		re.mu.Unlock()
		return fmt.Errorf("bridge %q not found", id)
	}

	re.bridges = append(re.bridges[:idx], re.bridges[idx+1:]...)
	re.mu.Unlock()

	re.saveToDisk()
	return nil
}

// GetRules returns a snapshot of all configured rules.
func (re *RuleEngine) GetRules() []Rule {
	re.mu.RLock()
	defer re.mu.RUnlock()
	res := make([]Rule, len(re.rules))
	copy(res, re.rules)
	return res
}

// GetRule finds a rule by ID.
func (re *RuleEngine) GetRule(id string) (*Rule, error) {
	re.mu.RLock()
	defer re.mu.RUnlock()
	for _, r := range re.rules {
		if r.ID == id {
			copyR := r
			return &copyR, nil
		}
	}
	return nil, fmt.Errorf("rule %q not found", id)
}

// UpdateRule updates or inserts a rule, re-compiling the matcher and saving to disk.
func (re *RuleEngine) UpdateRule(r Rule) error {
	if r.ID == "" {
		r.ID = fmt.Sprintf("rule_%d_%d", time.Now().UnixNano(), re.idSeq.Add(1))
	}
	if r.Name == "" {
		r.Name = r.ID
	}

	re.mu.Lock()
	found := false
	for i, existing := range re.rules {
		if existing.ID == r.ID {
			re.rules[i] = r
			found = true
			break
		}
	}
	if !found {
		re.rules = append(re.rules, r)
	}
	re.mu.Unlock()

	re.recompile()
	re.saveToDisk()
	return nil
}

// DeleteRule removes a rule by ID.
func (re *RuleEngine) DeleteRule(id string) error {
	re.mu.Lock()
	idx := -1
	for i, r := range re.rules {
		if r.ID == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		re.mu.Unlock()
		return fmt.Errorf("rule %q not found", id)
	}

	re.rules = append(re.rules[:idx], re.rules[idx+1:]...)
	re.mu.Unlock()

	re.recompile()
	re.saveToDisk()
	return nil
}

// TestMatch evaluates whether a given topic matches any active rules.
func (re *RuleEngine) TestMatch(topic string) []string {
	set := re.compiled.Load()
	if set == nil {
		return nil
	}
	var matchedIDs []string
	for _, cr := range set.rules {
		if cr.Matches(topic) {
			matchedIDs = append(matchedIDs, cr.Rule.ID)
		}
	}
	return matchedIDs
}

func (re *RuleEngine) saveToDisk() {
	if re.persistFile == "" {
		return
	}

	re.saveMu.Lock()
	defer re.saveMu.Unlock()

	re.mu.RLock()
	bridgesSnap := make([]Bridge, len(re.bridges))
	copy(bridgesSnap, re.bridges)
	rulesSnap := make([]Rule, len(re.rules))
	copy(rulesSnap, re.rules)
	re.mu.RUnlock()

	re.saveToDiskLocked(rulesSnap, bridgesSnap)
}

func (re *RuleEngine) saveToDiskLocked(rulesSnapshot []Rule, bridgesSnapshot []Bridge) {
	payload := dataIntegrationPersist{
		Bridges: bridgesSnapshot,
		Rules:   rulesSnapshot,
	}
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		log.Printf("[RuleEngine] Failed to marshal data integration config: %v", err)
		return
	}

	dir := filepath.Dir(re.persistFile)
	if dir != "" && dir != "." {
		_ = os.MkdirAll(dir, 0755)
	} else {
		dir = "."
	}

	tmp, err := os.CreateTemp(dir, filepath.Base(re.persistFile)+".tmp.*")
	if err != nil {
		log.Printf("[RuleEngine] Failed to create temporary config file: %v", err)
		return
	}
	tmpPath := tmp.Name()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		log.Printf("[RuleEngine] Failed to write temporary config file: %v", err)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		log.Printf("[RuleEngine] Failed to close temporary config file: %v", err)
		return
	}

	if err := os.Rename(tmpPath, re.persistFile); err != nil {
		_ = os.Remove(tmpPath)
		log.Printf("[RuleEngine] Failed to replace config file: %v", err)
	}
}

// MatchTopicFilter checks if topic matches an MQTT topic filter with $-prefix isolation.
func MatchTopicFilter(filter, topic string) bool {
	if filter == "" || topic == "" {
		return filter == topic
	}
	// MQTT §4.7.2: Filters starting with '+' or '#' must not match $-prefixed topics.
	if topic[0] == '$' && (filter[0] == '#' || filter[0] == '+') {
		return false
	}
	if filter == "#" || filter == topic {
		return true
	}
	if strings.HasSuffix(filter, "/#") {
		pfx := strings.TrimSuffix(filter, "/#")
		if !strings.Contains(pfx, "+") {
			return topic == pfx || (len(topic) > len(pfx) && topic[len(pfx)] == '/' && strings.HasPrefix(topic, pfx))
		}
		fParts := strings.Split(pfx, "/")
		tParts := strings.Split(topic, "/")
		if len(tParts) < len(fParts) {
			return false
		}
		for i := 0; i < len(fParts); i++ {
			if fParts[i] != "+" && fParts[i] != tParts[i] {
				return false
			}
		}
		return true
	}
	if strings.Contains(filter, "+") {
		return matchPattern(filter, topic)
	}
	return false
}

func matchPattern(filter, topic string) bool {
	fParts := strings.Split(filter, "/")
	tParts := strings.Split(topic, "/")
	if len(fParts) != len(tParts) {
		return false
	}
	for i := 0; i < len(fParts); i++ {
		if fParts[i] == "+" {
			continue
		}
		if fParts[i] != tParts[i] {
			return false
		}
	}
	return true
}

// ExtractBrokers is a helper to pull broker addresses from SinkConfig or slice.
func ExtractBrokers(cfg map[string]any) []string {
	if brokers := extractStringList(cfg, "brokers"); len(brokers) > 0 {
		return brokers
	}
	return extractStringList(cfg, "servers")
}
