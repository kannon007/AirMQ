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

	"github.com/kannon007/AirMQ/pkg/protocol"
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

type bridgeMetrics struct {
	delivered atomic.Uint64
	dropped   atomic.Uint64
	latencyMs atomic.Int64
}

type managedBridge struct {
	id      string
	cfg     Bridge
	sink    Sink
	breaker *CircuitBreaker
	spool   *DiskSpooler
	metrics *bridgeMetrics
	shared  bool
}

// Pipeline coordinates zero-overhead Ingest, Sharded RingBuffers, per-bridge batch disk spooling, and multi-bridge Egress workers.
type Pipeline struct {
	cfg             Config
	sink            Sink
	defaultBridgeID string
	ruleEngine      *RuleEngine
	shardedRing     *ShardedRingBuffer
	spool           *DiskSpooler
	breaker         *CircuitBreaker
	bridgesMu       sync.RWMutex
	bridges         map[string]*managedBridge
	stats           PipelineStats
	seq             atomic.Uint64
	ringPending     atomic.Int64
	drainCursor     atomic.Uint64
	closed          atomic.Bool
	ingestMu        sync.RWMutex
	stopCh          chan struct{}
	notifyCh        chan struct{}
	closeOnce       sync.Once
	workerWg        sync.WaitGroup
}

func sanitizeBridgeID(bridgeID string) string {
	if bridgeID == "" {
		return "_default"
	}
	var b strings.Builder
	b.Grow(len(bridgeID))
	for i := 0; i < len(bridgeID); i++ {
		c := bridgeID[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	res := b.String()
	if res == "" || res == "." || res == ".." {
		return "_default"
	}
	return res
}

func defaultBridgeIDForDriver(driver string) string {
	switch driver {
	case "kafka":
		return "bridge_kafka_default"
	case "redpanda":
		return "bridge_redpanda_default"
	case "nats":
		return "bridge_nats_default"
	default:
		return "bridge_" + sanitizeBridgeID(driver) + "_default"
	}
}

func cloneSinkConfig(src map[string]any) map[string]any {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]any, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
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

	driver := cfg.SinkDriver
	if driver == "" {
		if sink != nil {
			driver = sink.Name()
		} else {
			driver = "kafka"
		}
	}
	cfg.SinkDriver = driver
	defaultBridgeID := defaultBridgeIDForDriver(driver)

	defaultSpoolDir := filepath.Join(cfg.SpoolDir, sanitizeBridgeID(defaultBridgeID))
	spool, err := NewDiskSpooler(defaultSpoolDir, cfg.MaxSegmentSize, cfg.MaxDiskQuota)
	if err != nil {
		return nil, fmt.Errorf("pipeline: failed to init disk spooler: %w", err)
	}

	// Initialize Rule Engine with persistence
	ruleFile := filepath.Join(cfg.SpoolDir, "data_integration.json")
	if !fileExists(ruleFile) {
		legacyFile := filepath.Join(cfg.SpoolDir, "rules.json")
		if fileExists(legacyFile) {
			ruleFile = legacyFile
		}
	}
	ruleFileExisted := fileExists(ruleFile)

	filters := cfg.TopicFilters
	if len(filters) == 0 {
		filters = []string{"#"}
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

	if !ruleFileExisted {
		ensureDefaultBridgeInEngine(ruleEngine, defaultBridgeID, driver, cfg.SinkConfig)
	}

	p := &Pipeline{
		cfg:             cfg,
		sink:            sink,
		defaultBridgeID: defaultBridgeID,
		ruleEngine:      ruleEngine,
		shardedRing:     NewShardedRingBuffer(cfg.RingBufferSize, cfg.NumShards),
		spool:           spool,
		breaker:         NewCircuitBreaker(cfg.CircuitBreaker),
		bridges:         make(map[string]*managedBridge),
		stopCh:          make(chan struct{}),
		notifyCh:        make(chan struct{}, 4),
	}

	if p.sink != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = p.sink.Init(ctx, cfg.SinkConfig)
		cancel()
	}

	if err := p.initBridges(); err != nil {
		_ = spool.Close()
		return nil, err
	}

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

func ensureDefaultBridgeInEngine(re *RuleEngine, bridgeID, driver string, sinkCfg map[string]any) {
	if re == nil || bridgeID == "" {
		return
	}
	existing, err := re.GetBridge(bridgeID)
	if err == nil && existing != nil {
		if len(sinkCfg) > 0 {
			updated := *existing
			if brokers := ExtractBrokers(sinkCfg); len(brokers) > 0 {
				updated.Servers = brokers
			}
			merged := cloneSinkConfig(existing.Config)
			if merged == nil {
				merged = make(map[string]any, len(sinkCfg))
			}
			for k, v := range sinkCfg {
				merged[k] = v
			}
			updated.Config = merged
			_ = re.UpdateBridge(updated)
		}
		return
	}
	b := Bridge{
		ID:      bridgeID,
		Name:    fmt.Sprintf("%s 默认数据桥接", strings.ToUpper(driver)),
		Type:    driver,
		Servers: ExtractBrokers(sinkCfg),
		Config:  cloneSinkConfig(sinkCfg),
	}
	_ = re.UpdateBridge(b)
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

func (p *Pipeline) openBridgeSpool(bridgeID string) (*DiskSpooler, error) {
	if bridgeID == "" || bridgeID == p.defaultBridgeID {
		if p.spool != nil {
			return p.spool, nil
		}
	}
	dir := filepath.Join(p.cfg.SpoolDir, sanitizeBridgeID(bridgeID))
	return NewDiskSpooler(dir, p.cfg.MaxSegmentSize, p.cfg.MaxDiskQuota)
}

func (p *Pipeline) initBridges() error {
	if p.ruleEngine == nil {
		return nil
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
		sp, err := p.openBridgeSpool(b.ID)
		if err != nil {
			if s != nil && !shared {
				_ = s.Close()
			}
			return fmt.Errorf("pipeline: failed to init spooler for bridge %s: %w", b.ID, err)
		}
		p.bridges[b.ID] = &managedBridge{
			id:      b.ID,
			cfg:     b,
			sink:    s,
			breaker: br,
			spool:   sp,
			metrics: &bridgeMetrics{},
			shared:  shared,
		}
	}
	return nil
}

func (p *Pipeline) syncBridge(b Bridge) {
	p.bridgesMu.RLock()
	existing, ok := p.bridges[b.ID]
	p.bridgesMu.RUnlock()

	if ok && existing.sink != nil && existing.sink.Name() == b.Type {
		// Apply full Bridge.Config + Bridge.Servers changes (topic/subject/stream/tls/auth/servers)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = existing.sink.Init(ctx, mergeBridgeConfig(b))
		cancel()

		p.bridgesMu.Lock()
		cur := p.bridges[b.ID]
		if cur == existing {
			p.bridges[b.ID] = &managedBridge{
				id:      b.ID,
				cfg:     b,
				sink:    existing.sink,
				breaker: existing.breaker,
				spool:   existing.spool,
				metrics: existing.metrics,
				shared:  existing.shared,
			}
		}
		p.bridgesMu.Unlock()
		return
	}

	newSink, shared := p.instantiateBridgeSink(b)
	br := NewCircuitBreaker(p.cfg.CircuitBreaker)
	if shared {
		br = p.breaker
	}

	p.bridgesMu.Lock()
	cur, curOK := p.bridges[b.ID]
	var oldSink Sink
	var oldShared bool
	var sp *DiskSpooler
	var metrics *bridgeMetrics
	if curOK {
		oldSink = cur.sink
		oldShared = cur.shared
		sp = cur.spool
		metrics = cur.metrics
	}
	if metrics == nil {
		metrics = &bridgeMetrics{}
	}
	if sp == nil {
		var err error
		sp, err = p.openBridgeSpool(b.ID)
		if err != nil {
			log.Printf("[Pipeline] Failed to open spooler for bridge %s: %v", b.ID, err)
		}
	}
	p.bridges[b.ID] = &managedBridge{
		id:      b.ID,
		cfg:     b,
		sink:    newSink,
		breaker: br,
		spool:   sp,
		metrics: metrics,
		shared:  shared,
	}
	p.bridgesMu.Unlock()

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

	if ok {
		if mb.sink != nil && !mb.shared {
			_ = mb.sink.Close()
		}
		if mb.spool != nil && mb.spool != p.spool {
			_ = mb.spool.Close()
		}
	}
}

func (p *Pipeline) resolveBridgeTarget(bridgeID string) (mb *managedBridge, sink Sink, breaker *CircuitBreaker, spool *DiskSpooler) {
	if bridgeID != "" {
		p.bridgesMu.RLock()
		mb = p.bridges[bridgeID]
		if mb != nil {
			sink = mb.sink
			breaker = mb.breaker
			spool = mb.spool
		}
		p.bridgesMu.RUnlock()
		if mb != nil && sink != nil {
			return mb, sink, breaker, spool
		}
		// Deleted or unknown bridgeID must NOT silently fall back to p.sink
		return mb, nil, nil, nil
	}
	return nil, p.sink, p.breaker, p.spool
}

type bridgeSpoolCandidate struct {
	bridgeID string
	spool    *DiskSpooler
	breaker  *CircuitBreaker
}

func (p *Pipeline) collectSpoolCandidates() []bridgeSpoolCandidate {
	p.bridgesMu.RLock()
	candidates := make([]bridgeSpoolCandidate, 0, len(p.bridges)+1)
	seen := make(map[*DiskSpooler]struct{}, len(p.bridges)+1)
	for id, mb := range p.bridges {
		if mb != nil && mb.spool != nil {
			seen[mb.spool] = struct{}{}
			candidates = append(candidates, bridgeSpoolCandidate{
				bridgeID: id,
				spool:    mb.spool,
				breaker:  mb.breaker,
			})
		}
	}
	p.bridgesMu.RUnlock()

	if p.spool != nil {
		if _, ok := seen[p.spool]; !ok {
			candidates = append(candidates, bridgeSpoolCandidate{
				bridgeID: "",
				spool:    p.spool,
				breaker:  p.breaker,
			})
		}
	}
	return candidates
}

func (p *Pipeline) uniqueSpoolers() []*DiskSpooler {
	p.bridgesMu.RLock()
	seen := make(map[*DiskSpooler]struct{}, len(p.bridges)+1)
	res := make([]*DiskSpooler, 0, len(p.bridges)+1)
	for _, mb := range p.bridges {
		if mb != nil && mb.spool != nil {
			if _, ok := seen[mb.spool]; !ok {
				seen[mb.spool] = struct{}{}
				res = append(res, mb.spool)
			}
		}
	}
	p.bridgesMu.RUnlock()
	if p.spool != nil {
		if _, ok := seen[p.spool]; !ok {
			res = append(res, p.spool)
		}
	}
	return res
}

func (p *Pipeline) recordBridgeDropped(bridgeID string, n uint64) {
	if bridgeID == "" || n == 0 {
		return
	}
	p.bridgesMu.RLock()
	mb := p.bridges[bridgeID]
	p.bridgesMu.RUnlock()
	if mb != nil && mb.metrics != nil {
		mb.metrics.dropped.Add(n)
	}
}

// IngestDirect is called from MQTT Broker on the zero-copy fast path.
// It copies transient payload/key buffers into pooled Record storage and never touches disk or network.
func (p *Pipeline) IngestDirect(clientID string, topic string, payload []byte, qos byte) {
	if p.closed.Load() {
		return
	}
	p.ingestMu.RLock()
	defer p.ingestMu.RUnlock()
	if p.closed.Load() {
		return
	}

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
	if p.closed.Load() {
		ReleaseRecord(rec)
		return
	}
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

	pending := p.ringPending.Add(1)
	// Wake up egress worker when a full batch is ready (or if BatchSize <= 0); partial batches flush on FlushTimeout.
	if p.cfg.BatchSize <= 0 || pending >= int64(p.cfg.BatchSize) {
		select {
		case p.notifyCh <- struct{}{}:
		default:
		}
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

		// Keep processing batches until neither eligible disk spools nor ring buffers have pending data
		for {
			select {
			case <-p.stopCh:
				return
			default:
			}
			more := p.processOneBatch(workerID, &batchBuf)
			if !more {
				break
			}
		}
	}
}

func (p *Pipeline) processOneBatch(workerID int, batchBuf *[]*Record) bool {
	// 1. Priority Drain from per-bridge Disk Spoolers whose circuit breaker allows
	candidates := p.collectSpoolCandidates()
	if len(candidates) > 0 {
		startIdx := int(p.drainCursor.Add(1) % uint64(len(candidates)))
		for i := 0; i < len(candidates); i++ {
			cand := candidates[(startIdx+i)%len(candidates)]
			if cand.breaker != nil && !cand.breaker.CanAttempt() {
				continue
			}
			if !cand.spool.HasPending() {
				continue
			}
			spoolBatch, ack, err := cand.spool.PeekBatch(p.cfg.BatchSize)
			if err == nil && len(spoolBatch) > 0 {
				return p.dispatchSpoolBatch(cand.spool, spoolBatch, ack)
			}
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
	if p.ringPending.Add(-int64(len(*batchBuf))) < 0 {
		p.ringPending.Store(0)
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

// dispatchSpoolBatch delivers a peeked spool batch using two-phase commit:
// segments and read offsets only advance after downstream sink.SendBatch succeeds.
func (p *Pipeline) dispatchSpoolBatch(srcSpool *DiskSpooler, records []*Record, ack SpoolBatchAck) bool {
	if len(records) == 0 {
		_ = srcSpool.CommitBatch(ack)
		return true
	}

	firstBridge := records[0].BridgeID
	uniform := true
	for i := 1; i < len(records); i++ {
		if records[i].BridgeID != firstBridge {
			uniform = false
			break
		}
	}

	if !uniform {
		// Mixed-bridge spool batch: commit source batch after per-bridge dispatch re-spools any failures.
		ok := p.dispatchBatch(records, true)
		_ = srcSpool.CommitBatch(ack)
		return ok
	}

	mb, sink, breaker, spool := p.resolveBridgeTarget(firstBridge)
	if sink == nil {
		p.recordDroppedRecords(mb, records)
		_ = srcSpool.CommitBatch(ack)
		for _, r := range records {
			ReleaseRecord(r)
		}
		return false
	}
	if spool == nil {
		spool = srcSpool
	}

	if breaker != nil && !breaker.Allow() {
		srcSpool.AbortBatch(ack)
		for _, r := range records {
			ReleaseRecord(r)
		}
		return false
	}

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	var failed []*Record
	var sendErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				sendErr = fmt.Errorf("sink panic for bridge %q: %v", firstBridge, r)
			}
		}()
		failed, sendErr = sink.SendBatch(ctx, records)
	}()
	cancel()
	elapsedMs := time.Since(start).Milliseconds()

	if sendErr != nil {
		if breaker != nil {
			breaker.RecordFailure()
		}
		if len(failed) == 0 || len(failed) >= len(records) {
			// Full failure: leave records untouched in spool without re-appending.
			srcSpool.AbortBatch(ack)
			for _, r := range records {
				ReleaseRecord(r)
			}
			return false
		}

		// Partial success: commit peeked batch, re-spool only failed records, and account succeeded ones.
		p.spoolOrDropRecords(spool, mb, failed, true)
		_ = srcSpool.CommitBatch(ack)

		failedSet := make(map[*Record]struct{}, len(failed))
		for _, f := range failed {
			failedSet[f] = struct{}{}
		}
		var succeeded uint64
		for _, r := range records {
			if _, isFailed := failedSet[r]; !isFailed {
				succeeded++
				if p.ruleEngine != nil && r.RuleID != "" {
					p.ruleEngine.RecordDelivered(r.RuleID, 1)
				}
			}
		}
		if succeeded > 0 {
			if mb != nil && mb.metrics != nil {
				mb.metrics.delivered.Add(succeeded)
				mb.metrics.latencyMs.Store(elapsedMs)
			}
			p.stats.DrainedTotal.Add(succeeded)
		}

		for _, r := range records {
			ReleaseRecord(r)
		}
		return false
	}

	// Delivery succeeded: commit spool cursor/segment deletion AFTER SendBatch succeeded.
	_ = srcSpool.CommitBatch(ack)
	if breaker != nil {
		breaker.RecordSuccess()
	}
	n := uint64(len(records))
	if mb != nil && mb.metrics != nil {
		mb.metrics.delivered.Add(n)
		mb.metrics.latencyMs.Store(elapsedMs)
	}
	p.stats.DrainedTotal.Add(n)
	if p.ruleEngine != nil {
		for _, r := range records {
			if r.RuleID != "" {
				p.ruleEngine.RecordDelivered(r.RuleID, 1)
			}
		}
	}
	for _, r := range records {
		ReleaseRecord(r)
	}
	return true
}

func (p *Pipeline) recordDroppedRecords(mb *managedBridge, records []*Record) {
	n := uint64(len(records))
	if n == 0 {
		return
	}
	p.stats.DroppedTotal.Add(n)
	if mb != nil && mb.metrics != nil {
		mb.metrics.dropped.Add(n)
	}
	if p.ruleEngine != nil {
		for _, r := range records {
			if r.RuleID != "" {
				p.ruleEngine.RecordDropped(r.RuleID, 1)
			}
		}
	}
}

func (p *Pipeline) spoolOrDropRecords(spool *DiskSpooler, mb *managedBridge, records []*Record, fromSpool bool) {
	if len(records) == 0 {
		return
	}
	if spool == nil {
		p.recordDroppedRecords(mb, records)
		return
	}
	if err := spool.AppendBatch(records); err != nil {
		log.Printf("[Pipeline] Spool AppendBatch failed: %v (dropping %d records)", err, len(records))
		p.recordDroppedRecords(mb, records)
		return
	}
	if !fromSpool {
		p.stats.SpooledTotal.Add(uint64(len(records)))
	}
}

func (p *Pipeline) dispatchBridgeSubBatch(bridgeID string, subBatch []*Record, fromSpool bool) bool {
	mb, sink, breaker, spool := p.resolveBridgeTarget(bridgeID)
	if sink == nil {
		p.recordDroppedRecords(mb, subBatch)
		for _, r := range subBatch {
			ReleaseRecord(r)
		}
		return false
	}
	if spool == nil {
		spool = p.spool
	}

	if breaker != nil && !breaker.Allow() {
		p.spoolOrDropRecords(spool, mb, subBatch, fromSpool)
		for _, r := range subBatch {
			ReleaseRecord(r)
		}
		return false
	}

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	var failed []*Record
	var sendErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				sendErr = fmt.Errorf("sink panic for bridge %q: %v", bridgeID, r)
			}
		}()
		failed, sendErr = sink.SendBatch(ctx, subBatch)
	}()
	cancel()
	elapsedMs := time.Since(start).Milliseconds()

	if sendErr != nil {
		if breaker != nil {
			breaker.RecordFailure()
		}
		if len(failed) == 0 {
			failed = subBatch
		}
		p.spoolOrDropRecords(spool, mb, failed, fromSpool)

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
				if mb != nil && mb.metrics != nil {
					mb.metrics.delivered.Add(succeeded)
					mb.metrics.latencyMs.Store(elapsedMs)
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
	if mb != nil && mb.metrics != nil {
		mb.metrics.delivered.Add(n)
		mb.metrics.latencyMs.Store(elapsedMs)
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
			for _, sp := range p.uniqueSpoolers() {
				_ = sp.Sync()
			}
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
		p.closed.Store(true)
		p.ingestMu.Lock()
		p.ingestMu.Unlock()

		close(p.stopCh)
		p.workerWg.Wait()

		log.Println("[Pipeline] Closing: draining remaining in-flight records to disk spool...")
		// Drain remaining records from all shards to per-bridge disk spoolers in batches
		numShards := p.shardedRing.NumShards()
		drainBuf := make([]*Record, 0, p.cfg.BatchSize)
		for s := 0; s < numShards; s++ {
			for {
				drainBuf = p.shardedRing.PopBatch(s, p.cfg.BatchSize, drainBuf[:0])
				if len(drainBuf) == 0 {
					break
				}
				grouped := make(map[string][]*Record, 4)
				for _, r := range drainBuf {
					grouped[r.BridgeID] = append(grouped[r.BridgeID], r)
				}
				for bridgeID, sub := range grouped {
					var sp *DiskSpooler
					var mb *managedBridge
					if bridgeID == "" {
						sp = p.spool
					} else {
						mb, _, _, sp = p.resolveBridgeTarget(bridgeID)
					}
					p.spoolOrDropRecords(sp, mb, sub, false)
				}
				for _, r := range drainBuf {
					ReleaseRecord(r)
				}
			}
		}
		p.ringPending.Store(0)

		for _, sp := range p.uniqueSpoolers() {
			_ = sp.Close()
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
	var diskUsageBytes int64
	for _, sp := range p.uniqueSpoolers() {
		diskUsageBytes += sp.DiskUsage()
	}
	diskUsageMB := diskUsageBytes / (1024 * 1024)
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

func (p *Pipeline) buildBridgeStatus(b Bridge, ringPending int) BridgeStatus {
	p.bridgesMu.RLock()
	mb := p.bridges[b.ID]
	var cb *CircuitBreaker
	var sp *DiskSpooler
	var metrics *bridgeMetrics
	if mb != nil {
		cb = mb.breaker
		sp = mb.spool
		metrics = mb.metrics
	}
	p.bridgesMu.RUnlock()

	if cb == nil {
		cb = p.breaker
	}
	var delivered, dropped uint64
	var latencyMs int64
	if metrics != nil {
		delivered = metrics.delivered.Load()
		dropped = metrics.dropped.Load()
		latencyMs = metrics.latencyMs.Load()
	}

	pending := ringPending
	if sp != nil {
		pending += int(sp.PendingCount())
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
	ringCounts := p.shardedRing.CountByBridge()
	res := make([]BridgeStatus, 0, len(rawBridges))
	for _, b := range rawBridges {
		res = append(res, p.buildBridgeStatus(b, ringCounts[b.ID]))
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
	ringCounts := p.shardedRing.CountByBridge()
	st := p.buildBridgeStatus(*b, ringCounts[b.ID])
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
	var sink Sink
	var metrics *bridgeMetrics
	if mb != nil {
		sink = mb.sink
		metrics = mb.metrics
	}
	p.bridgesMu.RUnlock()

	var tempSink Sink
	if sink == nil {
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

	if metrics != nil {
		metrics.latencyMs.Store(elapsed)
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
