package pipeline

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mqtt/pkg/protocol"
)

type Config struct {
	SinkDriver      string
	SinkConfig      map[string]any
	TopicFilters    []string
	BatchSize       int
	FlushTimeout    time.Duration
	RingBufferSize  int
	NumShards       int
	SpoolDir        string
	MaxSegmentSize  int64
	MaxDiskQuota    int64
	CircuitBreaker  CircuitBreakerConfig
	TargetFormatter func(topic string, clientID string) (targetTopic string, key []byte)
}

// PipelineStats tracks streaming counters.
type PipelineStats struct {
	IngestedTotal    atomic.Uint64
	DirectSent       atomic.Uint64
	SpooledTotal     atomic.Uint64
	DrainedTotal     atomic.Uint64
	DroppedTotal     atomic.Uint64
	OverflowWarnings atomic.Uint64
}

type managedBridge struct {
	id        string
	cfg       Bridge
	sink      Sink
	breaker   *CircuitBreaker
	delivered atomic.Uint64
	dropped   atomic.Uint64
	latencyMs atomic.Int64
	shared    bool
}

// Pipeline coordinates zero-overhead Ingest, Sharded RingBuffers, batch disk spooling, and multi-bridge Egress workers.
type Pipeline struct {
	cfg         Config
	sink        Sink
	ruleEngine  *RuleEngine
	shardedRing *ShardedRingBuffer
	spool       *DiskSpooler
	breaker     *CircuitBreaker
	bridgesMu   sync.RWMutex
	bridges     map[string]*managedBridge
	stats       PipelineStats
	seq         atomic.Uint64
	stopCh      chan struct{}
	notifyCh    chan struct{}
	closeOnce   sync.Once
	workerWg    sync.WaitGroup
}

// NewPipeline initializes and launches the streaming pipeline with worker threads.
func NewPipeline(cfg Config, sink Sink) (*Pipeline, error) {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 1000
	}
	if cfg.FlushTimeout <= 0 {
		cfg.FlushTimeout = 20 * time.Millisecond
	}
	if cfg.RingBufferSize <= 0 {
		cfg.RingBufferSize = 65536
	}
	if cfg.NumShards <= 0 {
		cfg.NumShards = 8
	}
	if cfg.SpoolDir == "" {
		cfg.SpoolDir = "./data/pipeline_spool"
	}
	if cfg.TargetFormatter == nil {
		var topicCache sync.Map
		cfg.TargetFormatter = func(topic string, clientID string) (string, []byte) {
			if val, ok := topicCache.Load(topic); ok {
				return val.(string), StringToBytes(clientID)
			}
			target := strings.ReplaceAll(topic, "/", ".")
			topicCache.Store(topic, target)
			return target, StringToBytes(clientID)
		}
	}

	spool, err := NewDiskSpooler(cfg.SpoolDir, cfg.MaxSegmentSize, cfg.MaxDiskQuota)
	if err != nil {
		return nil, fmt.Errorf("pipeline: failed to init disk spooler: %w", err)
	}

	// Initialize Rule Engine with persistence
	ruleFile := filepath.Join(cfg.SpoolDir, "data_integration.json")
	if _, err := filepath.Glob(ruleFile); err != nil || !fileExists(ruleFile) {
		legacyFile := filepath.Join(cfg.SpoolDir, "rules.json")
		if fileExists(legacyFile) {
			ruleFile = legacyFile
		}
	}
	filters := cfg.TopicFilters
	if len(filters) == 0 {
		filters = []string{"#"}
	}
	driver := cfg.SinkDriver
	if driver == "" {
		if sink != nil {
			driver = sink.Name()
		} else {
			driver = "kafka"
		}
	}
	defaultBridgeID := "bridge_kafka_default"
	switch driver {
	case "nats":
		defaultBridgeID = "bridge_nats_default"
	case "redpanda":
		defaultBridgeID = "bridge_redpanda_default"
	}

	targetTopic := "mqtt_events"
	if t, ok := cfg.SinkConfig["topic"].(string); ok && t != "" {
		targetTopic = t
	} else if s, ok := cfg.SinkConfig["subject"].(string); ok && s != "" {
		targetTopic = s
	}

	defaultRule := &Rule{
		ID:            "rule_default",
		Name:          "默认全量消息流转",
		Description:   "将所有设备与客户端上报的消息流转至默认数据桥接",
		Enabled:       true,
		TopicFilters:  filters,
		PayloadFormat: "raw",
		Actions: []RuleAction{
			{
				BridgeID:    defaultBridgeID,
				TargetTopic: targetTopic,
				KeyStrategy: "client_id",
			},
		},
	}
	ruleEngine := NewRuleEngine(ruleFile, defaultRule)

	p := &Pipeline{
		cfg:         cfg,
		sink:        sink,
		ruleEngine:  ruleEngine,
		shardedRing: NewShardedRingBuffer(cfg.RingBufferSize, cfg.NumShards),
		spool:       spool,
		breaker:     NewCircuitBreaker(cfg.CircuitBreaker),
		bridges:     make(map[string]*managedBridge),
		stopCh:      make(chan struct{}),
		notifyCh:    make(chan struct{}, 4),
	}

	if p.sink != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = p.sink.Init(ctx, cfg.SinkConfig)
		cancel()
	}

	p.initBridges()

	// Launch fixed long-running Egress workers (e.g. 2 dedicated workers)
	numWorkers := 2
	for i := 0; i < numWorkers; i++ {
		p.workerWg.Add(1)
		go p.workerLoop(i)
	}

	// Launch periodic deferred fsync routine (1s flush)
	p.workerWg.Add(1)
	go p.syncLoop()

	return p, nil
}

func mergeBridgeConfig(b Bridge) map[string]any {
	cfg := make(map[string]any, len(b.Config)+2)
	for k, v := range b.Config {
		cfg[k] = v
	}
	if len(b.Servers) > 0 {
		serversCopy := make([]string, len(b.Servers))
		copy(serversCopy, b.Servers)
		cfg["servers"] = serversCopy
		cfg["brokers"] = serversCopy
	}
	return cfg
}

func (p *Pipeline) instantiateBridgeSink(b Bridge) (Sink, bool) {
	if p.sink != nil {
		if p.sink.Name() == "mock" && b.ID == "bridge_kafka_default" {
			return p.sink, true
		}
		if b.ID == "bridge_"+p.sink.Name()+"_default" {
			return p.sink, true
		}
	}

	s, err := CreateSink(b.Type)
	if err != nil {
		log.Printf("[Pipeline] Failed to create sink for bridge %s (type=%s): %v", b.ID, b.Type, err)
		return nil, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = s.Init(ctx, mergeBridgeConfig(b))
	cancel()
	return s, false
}

func (p *Pipeline) initBridges() {
	if p.ruleEngine == nil {
		return
	}
	bridges := p.ruleEngine.GetBridges()
	p.bridgesMu.Lock()
	defer p.bridgesMu.Unlock()

	for _, b := range bridges {
		s, shared := p.instantiateBridgeSink(b)
		br := NewCircuitBreaker(p.cfg.CircuitBreaker)
		if shared {
			br = p.breaker
		}
		p.bridges[b.ID] = &managedBridge{
			id:      b.ID,
			cfg:     b,
			sink:    s,
			breaker: br,
			shared:  shared,
		}
	}
}

func (p *Pipeline) syncBridge(b Bridge) {
	p.bridgesMu.Lock()
	defer p.bridgesMu.Unlock()

	existing, ok := p.bridges[b.ID]
	if ok && existing.sink != nil && existing.sink.Name() == b.Type {
		existing.cfg = b
		switch s := existing.sink.(type) {
		case *KafkaSink:
			if len(b.Servers) > 0 {
				s.UpdateBrokers(b.Servers)
			}
		case *RedpandaSink:
			if len(b.Servers) > 0 {
				s.UpdateBrokers(b.Servers)
			}
		case *NATSSink:
			if len(b.Servers) > 0 {
				s.UpdateServers(b.Servers)
			}
		default:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = existing.sink.Init(ctx, mergeBridgeConfig(b))
			cancel()
		}
		return
	}

	var oldSink Sink
	var oldShared bool
	if ok {
		oldSink = existing.sink
		oldShared = existing.shared
	}

	newSink, shared := p.instantiateBridgeSink(b)
	br := NewCircuitBreaker(p.cfg.CircuitBreaker)
	if shared {
		br = p.breaker
	}

	if ok {
		existing.cfg = b
		existing.sink = newSink
		existing.shared = shared
		if shared {
			existing.breaker = br
		}
	} else {
		p.bridges[b.ID] = &managedBridge{
			id:      b.ID,
			cfg:     b,
			sink:    newSink,
			breaker: br,
			shared:  shared,
		}
	}

	if oldSink != nil && !oldShared {
		_ = oldSink.Close()
	}
}

func (p *Pipeline) removeManagedBridge(id string) {
	p.bridgesMu.Lock()
	mb, ok := p.bridges[id]
	if ok {
		delete(p.bridges, id)
	}
	p.bridgesMu.Unlock()

	if ok && mb.sink != nil && !mb.shared {
		_ = mb.sink.Close()
	}
}

func (p *Pipeline) resolveBridgeTarget(bridgeID string) (mb *managedBridge, sink Sink, breaker *CircuitBreaker) {
	if bridgeID != "" {
		p.bridgesMu.RLock()
		mb = p.bridges[bridgeID]
		p.bridgesMu.RUnlock()
		if mb != nil && mb.sink != nil {
			return mb, mb.sink, mb.breaker
		}
	}
	return nil, p.sink, p.breaker
}

func (p *Pipeline) anyBreakerAllows() bool {
	p.bridgesMu.RLock()
	defer p.bridgesMu.RUnlock()

	if len(p.bridges) == 0 {
		return p.breaker.State() != CircuitOpen
	}
	for _, mb := range p.bridges {
		if mb.breaker != nil && mb.breaker.State() != CircuitOpen {
			return true
		}
	}
	if p.breaker != nil && p.breaker.State() != CircuitOpen {
		return true
	}
	// Check if any Open breaker's RecoveryTimeout has elapsed by checking state/Allow during dispatch,
	// or probe primary/bridge Allow() safely. Let's check p.breaker and bridge breakers:
	for _, mb := range p.bridges {
		if mb.breaker != nil {
			mb.breaker.mu.RLock()
			ready := mb.breaker.state == CircuitOpen && time.Since(mb.breaker.openedAt) >= mb.breaker.cfg.RecoveryTimeout
			mb.breaker.mu.RUnlock()
			if ready {
				return true
			}
		}
	}
	if p.breaker != nil {
		p.breaker.mu.RLock()
		ready := p.breaker.state == CircuitOpen && time.Since(p.breaker.openedAt) >= p.breaker.cfg.RecoveryTimeout
		p.breaker.mu.RUnlock()
		if ready {
			return true
		}
	}
	return false
}

func (p *Pipeline) recordBridgeDropped(bridgeID string, n uint64) {
	if bridgeID == "" || n == 0 {
		return
	}
	p.bridgesMu.RLock()
	mb := p.bridges[bridgeID]
	p.bridgesMu.RUnlock()
	if mb != nil {
		mb.dropped.Add(n)
	}
}

// IngestDirect is called from MQTT Broker on the zero-copy fast path.
// It copies transient payload/key buffers into pooled Record storage and never touches disk or network.
func (p *Pipeline) IngestDirect(clientID string, topic string, payload []byte, qos byte) {
	if p.ruleEngine != nil {
		records := p.ruleEngine.Evaluate(clientID, topic, payload, qos)
		if len(records) == 0 {
			return
		}
		for _, rec := range records {
			p.enqueueRecord(rec, clientID)
		}
		return
	}

	if !p.matchTopic(topic) {
		return
	}

	// Acquire pre-allocated record from pool and copy into pooled backing arrays
	rec := AcquireRecord()
	rec.ID = p.seq.Add(1)
	rec.Topic = topic
	target, key := p.cfg.TargetFormatter(topic, clientID)
	rec.Target = target
	if len(key) > 0 {
		rec.Key = append(rec.Key[:0], key...)
	}
	rec.Value = append(rec.Value[:0], payload...)
	rec.Timestamp = time.Now()
	rec.QoS = qos

	p.enqueueRecord(rec, clientID)
}

func (p *Pipeline) enqueueRecord(rec *Record, clientID string) {
	p.stats.IngestedTotal.Add(1)
	hash := HashString(clientID)
	accepted, overflow := p.shardedRing.Push(hash, rec)
	if !accepted {
		p.stats.DroppedTotal.Add(1)
		if p.ruleEngine != nil && rec.RuleID != "" {
			p.ruleEngine.RecordDropped(rec.RuleID, 1)
		}
		if rec.BridgeID != "" {
			p.recordBridgeDropped(rec.BridgeID, 1)
		}
		ReleaseRecord(rec)
		return
	}
	if overflow {
		p.stats.OverflowWarnings.Add(1)
	}

	// Wake up egress worker non-blockingly (0 allocations, ~10ns)
	select {
	case p.notifyCh <- struct{}{}:
	default:
	}
}

// Ingest wraps IngestDirect for standard PublishPacket.
func (p *Pipeline) Ingest(clientID string, pkt *protocol.PublishPacket) {
	p.IngestDirect(clientID, pkt.Topic, pkt.Payload, pkt.QoS)
}

func (p *Pipeline) matchTopic(topic string) bool {
	if len(p.cfg.TopicFilters) == 0 {
		return true
	}
	for _, filter := range p.cfg.TopicFilters {
		if MatchTopicFilter(filter, topic) {
			return true
		}
	}
	return false
}

// workerLoop collects batches from assigned shards, managing network dispatching and disk spooling.
func (p *Pipeline) workerLoop(workerID int) {
	defer p.workerWg.Done()

	ticker := time.NewTicker(p.cfg.FlushTimeout)
	defer ticker.Stop()

	batchBuf := make([]*Record, 0, p.cfg.BatchSize)

	for {
		select {
		case <-p.stopCh:
			return
		case <-p.notifyCh:
		case <-ticker.C:
		}

		// Keep processing batches until neither disk spool nor ring buffers have pending data
		for {
			more := p.processOneBatch(workerID, &batchBuf)
			if !more {
				break
			}
		}
	}
}

func (p *Pipeline) processOneBatch(workerID int, batchBuf *[]*Record) bool {
	// 1. Priority Drain from Disk Spooler
	if p.spool.HasPending() && p.anyBreakerAllows() {
		spoolBatch, err := p.spool.ReadBatch(p.cfg.BatchSize)
		if err == nil && len(spoolBatch) > 0 {
			return p.dispatchBatch(spoolBatch, true)
		}
	}

	// 2. Collect Batch from assigned shards in round-robin fashion
	*batchBuf = (*batchBuf)[:0]
	numShards := p.shardedRing.NumShards()
	for s := 0; s < numShards; s++ {
		shardIdx := (workerID*numShards/2 + s) % numShards
		*batchBuf = p.shardedRing.PopBatch(shardIdx, p.cfg.BatchSize-len(*batchBuf), *batchBuf)
		if len(*batchBuf) >= p.cfg.BatchSize {
			break
		}
	}

	if len(*batchBuf) == 0 {
		return false
	}

	// 3. Dispatch batch grouped by BridgeID
	p.dispatchBatch(*batchBuf, false)

	return len(*batchBuf) >= p.cfg.BatchSize
}

func (p *Pipeline) dispatchBatch(records []*Record, fromSpool bool) bool {
	if len(records) == 0 {
		return true
	}

	// Fast path: check if all records target the same bridge
	firstBridge := records[0].BridgeID
	uniform := true
	for i := 1; i < len(records); i++ {
		if records[i].BridgeID != firstBridge {
			uniform = false
			break
		}
	}

	if uniform {
		return p.dispatchBridgeSubBatch(firstBridge, records, fromSpool)
	}

	// Multi-bridge path: partition records by BridgeID
	grouped := make(map[string][]*Record, 4)
	for _, r := range records {
		grouped[r.BridgeID] = append(grouped[r.BridgeID], r)
	}

	allOK := true
	for bridgeID, subBatch := range grouped {
		if !p.dispatchBridgeSubBatch(bridgeID, subBatch, fromSpool) {
			allOK = false
		}
	}
	return allOK
}

func (p *Pipeline) dispatchBridgeSubBatch(bridgeID string, subBatch []*Record, fromSpool bool) bool {
	mb, sink, breaker := p.resolveBridgeTarget(bridgeID)
	if sink == nil {
		p.stats.DroppedTotal.Add(uint64(len(subBatch)))
		if mb != nil {
			mb.dropped.Add(uint64(len(subBatch)))
		}
		if p.ruleEngine != nil {
			for _, r := range subBatch {
				if r.RuleID != "" {
					p.ruleEngine.RecordDropped(r.RuleID, 1)
				}
			}
		}
		for _, r := range subBatch {
			ReleaseRecord(r)
		}
		return false
	}

	if breaker != nil && !breaker.Allow() {
		_ = p.spool.AppendBatch(subBatch)
		if !fromSpool {
			p.stats.SpooledTotal.Add(uint64(len(subBatch)))
		}
		for _, r := range subBatch {
			ReleaseRecord(r)
		}
		return false
	}

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	failed, sendErr := sink.SendBatch(ctx, subBatch)
	cancel()
	elapsedMs := time.Since(start).Milliseconds()

	if sendErr != nil {
		if breaker != nil {
			breaker.RecordFailure()
		}
		if len(failed) == 0 {
			failed = subBatch
		}
		_ = p.spool.AppendBatch(failed)
		if !fromSpool {
			p.stats.SpooledTotal.Add(uint64(len(failed)))
		}

		// Account for any partially succeeded records in subBatch
		if len(failed) < len(subBatch) {
			failedSet := make(map[*Record]struct{}, len(failed))
			for _, f := range failed {
				failedSet[f] = struct{}{}
			}
			succeeded := uint64(0)
			for _, r := range subBatch {
				if _, isFailed := failedSet[r]; !isFailed {
					succeeded++
					if p.ruleEngine != nil && r.RuleID != "" {
						p.ruleEngine.RecordDelivered(r.RuleID, 1)
					}
				}
			}
			if succeeded > 0 {
				if mb != nil {
					mb.delivered.Add(succeeded)
					mb.latencyMs.Store(elapsedMs)
				}
				if fromSpool {
					p.stats.DrainedTotal.Add(succeeded)
				} else {
					p.stats.DirectSent.Add(succeeded)
				}
			}
		}

		for _, r := range subBatch {
			ReleaseRecord(r)
		}
		return false
	}

	if breaker != nil {
		breaker.RecordSuccess()
	}
	n := uint64(len(subBatch))
	if mb != nil {
		mb.delivered.Add(n)
		mb.latencyMs.Store(elapsedMs)
	}
	if fromSpool {
		p.stats.DrainedTotal.Add(n)
	} else {
		p.stats.DirectSent.Add(n)
	}
	if p.ruleEngine != nil {
		for _, r := range subBatch {
			if r.RuleID != "" {
				p.ruleEngine.RecordDelivered(r.RuleID, 1)
			}
		}
	}

	for _, r := range subBatch {
		ReleaseRecord(r)
	}
	return true
}

// syncLoop executes deferred fsync every 1 second to flush PageCache without stalling writers.
func (p *Pipeline) syncLoop() {
	defer p.workerWg.Done()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			_ = p.spool.Sync()
		}
	}
}

// Stats returns a snapshot of pipeline streaming metrics.
func (p *Pipeline) Stats() (ingested, direct, spooled, drained, dropped uint64) {
	return p.stats.IngestedTotal.Load(),
		p.stats.DirectSent.Load(),
		p.stats.SpooledTotal.Load(),
		p.stats.DrainedTotal.Load(),
		p.stats.DroppedTotal.Load()
}

// Close gracefully flushes remaining memory buffers to disk spooler and closes files and bridge sinks.
func (p *Pipeline) Close() error {
	p.closeOnce.Do(func() {
		close(p.stopCh)
		p.workerWg.Wait()

		log.Println("[Pipeline] Closing: draining remaining in-flight records to disk spool...")
		// Drain remaining records from all shards to disk in batches
		numShards := p.shardedRing.NumShards()
		drainBuf := make([]*Record, 0, p.cfg.BatchSize)
		for s := 0; s < numShards; s++ {
			for {
				drainBuf = p.shardedRing.PopBatch(s, p.cfg.BatchSize, drainBuf[:0])
				if len(drainBuf) == 0 {
					break
				}
				_ = p.spool.AppendBatch(drainBuf)
				p.stats.SpooledTotal.Add(uint64(len(drainBuf)))
				for _, r := range drainBuf {
					ReleaseRecord(r)
				}
			}
		}

		if p.spool != nil {
			_ = p.spool.Close()
		}

		p.bridgesMu.Lock()
		for _, mb := range p.bridges {
			if mb.sink != nil && !mb.shared {
				_ = mb.sink.Close()
			}
		}
		p.bridgesMu.Unlock()

		if p.sink != nil {
			_ = p.sink.Close()
		}
	})
	return nil
}

// PipelineSnapshot captures runtime state for management monitoring.
type PipelineSnapshot struct {
	SinkDriver       string
	CircuitBreaker   string
	IngestedTotal    uint64
	DirectSent       uint64
	SpooledTotal     uint64
	DrainedTotal     uint64
	DroppedTotal     uint64
	OverflowWarnings uint64
	DiskUsageMB      int64
	MaxDiskQuotaGB   int64
}

// Snapshot returns point-in-time statistics.
func (p *Pipeline) Snapshot() PipelineSnapshot {
	cbState := "closed"
	if p.breaker != nil {
		cbState = p.breaker.State().String()
	}
	var diskUsageMB int64
	if p.spool != nil {
		diskUsageMB = p.spool.DiskUsage() / (1024 * 1024)
	}
	maxGB := p.cfg.MaxDiskQuota / (1024 * 1024 * 1024)

	return PipelineSnapshot{
		SinkDriver:       p.cfg.SinkDriver,
		CircuitBreaker:   cbState,
		IngestedTotal:    p.stats.IngestedTotal.Load(),
		DirectSent:       p.stats.DirectSent.Load(),
		SpooledTotal:     p.stats.SpooledTotal.Load(),
		DrainedTotal:     p.stats.DrainedTotal.Load(),
		DroppedTotal:     p.stats.DroppedTotal.Load(),
		OverflowWarnings: p.stats.OverflowWarnings.Load(),
		DiskUsageMB:      diskUsageMB,
		MaxDiskQuotaGB:   maxGB,
	}
}

// RuleEngine returns the underlying rule engine instance.
func (p *Pipeline) RuleEngine() *RuleEngine {
	return p.ruleEngine
}

func (p *Pipeline) ruleBreakerStatus(r Rule) (connected bool, cbState string) {
	cb := p.breaker
	if len(r.Actions) > 0 && r.Actions[0].BridgeID != "" {
		p.bridgesMu.RLock()
		mb := p.bridges[r.Actions[0].BridgeID]
		p.bridgesMu.RUnlock()
		if mb != nil && mb.breaker != nil {
			cb = mb.breaker
		}
	}
	if cb == nil {
		return true, "closed"
	}
	st := cb.State()
	return st != CircuitOpen, st.String()
}

// GetRules returns a snapshot of rules with current runtime status.
func (p *Pipeline) GetRules() []RuleStatus {
	if p.ruleEngine == nil {
		return nil
	}
	rawRules := p.ruleEngine.GetRules()
	pending := p.shardedRing.TotalLen()
	res := make([]RuleStatus, 0, len(rawRules))
	for _, r := range rawRules {
		matched, delivered, dropped := p.ruleEngine.GetRuleCounters(r.ID)
		connected, cbState := p.ruleBreakerStatus(r)
		res = append(res, RuleStatus{
			Rule:           r,
			Connected:      connected,
			CircuitBreaker: cbState,
			TotalMatched:   matched,
			TotalDelivered: delivered,
			QueuePending:   pending,
			TotalDropped:   dropped,
		})
	}
	return res
}

// GetRule returns a single rule status.
func (p *Pipeline) GetRule(id string) (*RuleStatus, error) {
	if p.ruleEngine == nil {
		return nil, fmt.Errorf("rule engine not initialized")
	}
	r, err := p.ruleEngine.GetRule(id)
	if err != nil {
		return nil, err
	}
	matched, delivered, dropped := p.ruleEngine.GetRuleCounters(r.ID)
	connected, cbState := p.ruleBreakerStatus(*r)
	return &RuleStatus{
		Rule:           *r,
		Connected:      connected,
		CircuitBreaker: cbState,
		TotalMatched:   matched,
		TotalDelivered: delivered,
		QueuePending:   p.shardedRing.TotalLen(),
		TotalDropped:   dropped,
	}, nil
}

// UpdateRule updates a rule in the rule engine.
func (p *Pipeline) UpdateRule(r Rule) error {
	if p.ruleEngine == nil {
		return fmt.Errorf("rule engine not initialized")
	}
	return p.ruleEngine.UpdateRule(r)
}

// PingRule tests network connectivity to the target bridge(s) referenced by the rule.
func (p *Pipeline) PingRule(ctx context.Context, id string) (*RulePingResult, error) {
	if p.ruleEngine == nil {
		return nil, fmt.Errorf("rule engine not initialized")
	}
	r, err := p.ruleEngine.GetRule(id)
	if err != nil {
		return nil, err
	}

	if len(r.Actions) > 0 && r.Actions[0].BridgeID != "" {
		return p.PingBridge(ctx, r.Actions[0].BridgeID)
	}

	start := time.Now()
	if p.sink == nil {
		return &RulePingResult{
			Success:   false,
			LatencyMs: 0,
			Target:    "none",
			Message:   "no sink or action bridge configured",
		}, nil
	}
	err = p.sink.Ping(ctx)
	elapsed := time.Since(start).Milliseconds()
	if err != nil {
		return &RulePingResult{
			Success:   false,
			LatencyMs: elapsed,
			Target:    p.sink.Name(),
			Message:   err.Error(),
		}, nil
	}
	return &RulePingResult{
		Success:   true,
		LatencyMs: elapsed,
		Target:    p.sink.Name(),
		Message:   "connection test passed",
	}, nil
}

// DeleteRule removes a rule by ID.
func (p *Pipeline) DeleteRule(id string) error {
	if p.ruleEngine == nil {
		return fmt.Errorf("rule engine not initialized")
	}
	return p.ruleEngine.DeleteRule(id)
}

// TestMatchTopic returns which rules match the given MQTT topic.
func (p *Pipeline) TestMatchTopic(topic string) []string {
	if p.ruleEngine == nil {
		return nil
	}
	return p.ruleEngine.TestMatch(topic)
}

func (p *Pipeline) buildBridgeStatus(b Bridge, pending int) BridgeStatus {
	p.bridgesMu.RLock()
	mb := p.bridges[b.ID]
	p.bridgesMu.RUnlock()

	cb := p.breaker
	var delivered, dropped uint64
	var latencyMs int64
	if mb != nil {
		if mb.breaker != nil {
			cb = mb.breaker
		}
		delivered = mb.delivered.Load()
		dropped = mb.dropped.Load()
		latencyMs = mb.latencyMs.Load()
	}

	cbState := "closed"
	status := "connected"
	if cb != nil {
		st := cb.State()
		cbState = st.String()
		if st == CircuitOpen {
			status = "disconnected"
		}
	}

	return BridgeStatus{
		Bridge:         b,
		Status:         status,
		CircuitBreaker: cbState,
		DeliveredTotal: delivered,
		PendingTotal:   pending,
		DroppedTotal:   dropped,
		LatencyMs:      latencyMs,
	}
}

// GetBridges returns all data bridges with runtime telemetry.
func (p *Pipeline) GetBridges() []BridgeStatus {
	if p.ruleEngine == nil {
		return nil
	}
	rawBridges := p.ruleEngine.GetBridges()
	pending := p.shardedRing.TotalLen()
	res := make([]BridgeStatus, 0, len(rawBridges))
	for _, b := range rawBridges {
		res = append(res, p.buildBridgeStatus(b, pending))
	}
	return res
}

// GetBridge returns a single data bridge status.
func (p *Pipeline) GetBridge(id string) (*BridgeStatus, error) {
	if p.ruleEngine == nil {
		return nil, fmt.Errorf("rule engine not initialized")
	}
	b, err := p.ruleEngine.GetBridge(id)
	if err != nil {
		return nil, err
	}
	st := p.buildBridgeStatus(*b, p.shardedRing.TotalLen())
	return &st, nil
}

// UpdateBridge updates bridge configuration and hot-reloads drivers.
func (p *Pipeline) UpdateBridge(b Bridge) error {
	if p.ruleEngine == nil {
		return fmt.Errorf("rule engine not initialized")
	}
	if b.Type == "" {
		b.Type = "kafka"
	}
	if b.ID == "" {
		b.ID = fmt.Sprintf("bridge_%s_%d_%d", b.Type, time.Now().UnixNano(), p.ruleEngine.idSeq.Add(1))
	}
	if err := p.ruleEngine.UpdateBridge(b); err != nil {
		return err
	}
	p.syncBridge(b)
	return nil
}

// DeleteBridge deletes a bridge by ID and closes its managed sink.
func (p *Pipeline) DeleteBridge(id string) error {
	if p.ruleEngine == nil {
		return fmt.Errorf("rule engine not initialized")
	}
	if err := p.ruleEngine.DeleteBridge(id); err != nil {
		return err
	}
	p.removeManagedBridge(id)
	return nil
}

// PingBridge actively probes connectivity using the target bridge's real Sink.Ping(ctx).
func (p *Pipeline) PingBridge(ctx context.Context, id string) (*RulePingResult, error) {
	if p.ruleEngine == nil {
		return nil, fmt.Errorf("rule engine not initialized")
	}
	b, err := p.ruleEngine.GetBridge(id)
	if err != nil {
		return nil, err
	}

	target := strings.Join(b.Servers, ",")
	if target == "" {
		target = b.Type
	}

	p.bridgesMu.RLock()
	mb := p.bridges[id]
	p.bridgesMu.RUnlock()

	var sink Sink
	var tempSink Sink
	if mb != nil && mb.sink != nil {
		sink = mb.sink
	} else {
		s, sErr := CreateSink(b.Type)
		if sErr != nil {
			return &RulePingResult{
				Success:   false,
				LatencyMs: 0,
				Target:    target,
				Message:   sErr.Error(),
			}, nil
		}
		_ = s.Init(ctx, mergeBridgeConfig(*b))
		sink = s
		tempSink = s
	}
	if tempSink != nil {
		defer tempSink.Close()
	}

	start := time.Now()
	pingErr := sink.Ping(ctx)
	elapsed := time.Since(start).Milliseconds()

	if mb != nil {
		mb.latencyMs.Store(elapsed)
	}

	if pingErr != nil {
		return &RulePingResult{
			Success:   false,
			LatencyMs: elapsed,
			Target:    target,
			Message:   pingErr.Error(),
		}, nil
	}

	return &RulePingResult{
		Success:   true,
		LatencyMs: elapsed,
		Target:    target,
		Message:   "connection test passed",
	}, nil
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}
