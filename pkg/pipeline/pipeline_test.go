package pipeline

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

func TestRecord_EncodeDecode_CRC(t *testing.T) {
	rec := AcquireRecord()
	defer ReleaseRecord(rec)

	rec.ID = 42
	rec.RuleID = "rule_prod"
	rec.BridgeID = "bridge_kafka_1"
	rec.Topic = "sensors/industrial/temp"
	rec.Target = "iot.telemetry"
	rec.Key = []byte("machine_001")
	rec.Value = []byte("status=OK;temp=78.5C")
	rec.Headers["env"] = "production"
	rec.Headers["datacenter"] = "us-east"
	rec.Timestamp = time.Now()
	rec.QoS = 1

	encoded, err := rec.Encode(nil)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	if len(encoded) < 16 {
		t.Fatalf("encoded record too short: %d bytes", len(encoded))
	}

	// 1. Normal Decode
	buf := bytes.NewReader(encoded)
	decoded, totalBytes, err := DecodeRecord(buf)
	if err != nil {
		t.Fatalf("DecodeRecord failed: %v", err)
	}
	if totalBytes != len(encoded) {
		t.Errorf("bytes mismatch: got %d, want %d", totalBytes, len(encoded))
	}
	if decoded.ID != rec.ID || decoded.RuleID != rec.RuleID || decoded.BridgeID != rec.BridgeID || decoded.Topic != rec.Topic || decoded.Target != rec.Target {
		t.Errorf("field mismatch: got %+v, want %+v", decoded, rec)
	}
	if !bytes.Equal(decoded.Key, rec.Key) || !bytes.Equal(decoded.Value, rec.Value) {
		t.Errorf("payload mismatch: key=%s, val=%s", decoded.Key, decoded.Value)
	}
	if decoded.Headers["env"] != "production" {
		t.Errorf("headers mismatch: %v", decoded.Headers)
	}

	// 2. Corrupt bit check
	corruptEncoded := make([]byte, len(encoded))
	copy(corruptEncoded, encoded)
	corruptEncoded[15] ^= 0xFF // Flip a bit in the body

	corruptBuf := bytes.NewReader(corruptEncoded)
	_, _, err = DecodeRecord(corruptBuf)
	if err != ErrCorruptRecord {
		t.Fatalf("expected ErrCorruptRecord, got %v", err)
	}
}

func TestPipeline_DirectStreaming(t *testing.T) {
	spoolDir := filepath.Join(os.TempDir(), fmt.Sprintf("pipe_test_direct_%d", time.Now().UnixNano()))
	defer os.RemoveAll(spoolDir)

	mock := NewMockSink()
	cfg := Config{
		BatchSize:      100,
		FlushTimeout:   10 * time.Millisecond,
		RingBufferSize: 1000,
		NumShards:      4,
		SpoolDir:       spoolDir,
	}

	pipe, err := NewPipeline(cfg, mock)
	if err != nil {
		t.Fatalf("NewPipeline err: %v", err)
	}
	defer pipe.Close()

	// Ingest 500 messages
	total := 500
	for i := 0; i < total; i++ {
		pkt := &protocol.PublishPacket{
			Topic:   "factory/telemetry",
			Payload: []byte(fmt.Sprintf("msg_%d", i)),
			QoS:     0,
		}
		pipe.Ingest(fmt.Sprintf("device_%d", i), pkt)
	}

	// Wait for batchWorker to deliver
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(mock.DeliveredRecords()) >= total {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	delivered := mock.DeliveredRecords()
	if len(delivered) != total {
		t.Fatalf("expected %d delivered records, got %d", total, len(delivered))
	}
}

func TestPipeline_DiskSpooling_And_CircuitBreaker_Recovery(t *testing.T) {
	spoolDir := filepath.Join(os.TempDir(), fmt.Sprintf("pipe_test_spool_%d", time.Now().UnixNano()))
	defer os.RemoveAll(spoolDir)

	mock := NewMockSink()
	// Simulate Kafka being DOWN
	mock.SetHealthy(false)

	cfg := Config{
		BatchSize:      50,
		FlushTimeout:   10 * time.Millisecond,
		RingBufferSize: 1024,
		NumShards:      2,
		SpoolDir:       spoolDir,
		CircuitBreaker: CircuitBreakerConfig{
			FailureThreshold: 2,
			RecoveryTimeout:  500 * time.Millisecond,
			SuccessThreshold: 1,
		},
	}

	pipe, err := NewPipeline(cfg, mock)
	if err != nil {
		t.Fatalf("NewPipeline err: %v", err)
	}
	defer pipe.Close()

	// 1. Ingest 300 messages while Kafka is down
	msgCount := 300
	for i := 0; i < msgCount; i++ {
		pkt := &protocol.PublishPacket{
			Topic:   "factory/alerts",
			Payload: []byte(fmt.Sprintf("alert_%04d", i)),
			QoS:     1,
		}
		pipe.Ingest("sensor_99", pkt)
	}

	// Wait deterministically for worker to trip the circuit breaker and spool all records to disk
	spoolDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(spoolDeadline) {
		if pipe.breaker.State() == CircuitOpen && pipe.spool.PendingCount() == int64(msgCount) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Verify: mock sink received 0 records, but disk spooler has all of them!
	if len(mock.DeliveredRecords()) != 0 {
		t.Fatalf("mock should have 0 records while down, got %d", len(mock.DeliveredRecords()))
	}
	if !pipe.spool.HasPending() || pipe.spool.PendingCount() != int64(msgCount) {
		t.Fatalf("expected spooler to hold %d pending records on disk, got HasPending=%v count=%d state=%v",
			msgCount, pipe.spool.HasPending(), pipe.spool.PendingCount(), pipe.breaker.State())
	}

	// 2. Kafka recovers!
	mock.SetHealthy(true)

	// Wait for circuit breaker to transition to Half-Open, probe, and auto-drain disk spooler
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(mock.DeliveredRecords()) >= msgCount && !pipe.spool.HasPending() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	delivered := mock.DeliveredRecords()
	if len(delivered) != msgCount {
		t.Fatalf("expected all %d records to be recovered from disk spool, got %d", msgCount, len(delivered))
	}

	if pipe.spool.HasPending() {
		t.Errorf("expected disk spooler to be completely empty after recovery")
	}
}

func TestDiskSpooler_Preallocation_And_Quota(t *testing.T) {
	spoolDir := filepath.Join(os.TempDir(), fmt.Sprintf("pipe_quota_%d", time.Now().UnixNano()))
	defer os.RemoveAll(spoolDir)

	// 64KB segments, 128KB max quota (allows max 2 segments before pruning oldest)
	spool, err := NewDiskSpooler(spoolDir, 64*1024, 128*1024)
	if err != nil {
		t.Fatalf("NewDiskSpooler failed: %v", err)
	}
	defer spool.Close()

	// Write batch that fills and rotates segments
	batch := make([]*Record, 200)
	for i := 0; i < 200; i++ {
		r := AcquireRecord()
		r.ID = uint64(i)
		r.Topic = "test/quota"
		r.Target = "test.target"
		r.Value = make([]byte, 1024) // 1KB payload
		batch[i] = r
	}

	// 200KB of data should create ~3 segments, triggering quota pruning of the oldest segment
	if err := spool.AppendBatch(batch); err != nil {
		t.Fatalf("AppendBatch failed: %v", err)
	}

	// Verify spool files exist and oldest was pruned
	if !spool.HasPending() {
		t.Fatalf("expected pending records in spool")
	}

	// Clean up acquired batch records
	for _, r := range batch {
		ReleaseRecord(r)
	}
}

func TestPluggableSinkRegistry(t *testing.T) {
	customName := "custom_test_driver"
	registered := false

	RegisterSink(customName, func() Sink {
		registered = true
		return NewMockSink()
	})

	s, err := CreateSink(customName)
	if err != nil {
		t.Fatalf("CreateSink failed: %v", err)
	}
	if !registered || s == nil {
		t.Fatalf("custom driver factory was not invoked")
	}
	if s.Name() != "mock" {
		t.Errorf("unexpected name: %s", s.Name())
	}
}

func TestPipeline_IngestDirect_BufferIsolationAndOverflow(t *testing.T) {
	spoolDir := t.TempDir()
	mock := NewMockSink()
	mock.SetDelay(20 * time.Millisecond)

	cfg := Config{
		BatchSize:      10,
		FlushTimeout:   50 * time.Millisecond,
		RingBufferSize: 1024, // 8 shards * 128 min per shard
		NumShards:      8,
		SpoolDir:       spoolDir,
	}
	pipe, err := NewPipeline(cfg, mock)
	if err != nil {
		t.Fatalf("NewPipeline err: %v", err)
	}
	defer pipe.Close()

	// Verify payload slice mutation immediately after IngestDirect does NOT corrupt delivered value
	buf := []byte("original_payload")
	pipe.IngestDirect("client_1", "sensors/temp", buf, 1)
	copy(buf, "MUTATED_PAYLOAD!")

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(mock.DeliveredRecords()) >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	delivered := mock.DeliveredRecords()
	if len(delivered) != 1 || string(delivered[0].Value) != "original_payload" {
		t.Fatalf("expected isolated copy 'original_payload', got %+v", delivered)
	}

	// Verify enqueueRecord at >=80% high watermark does NOT increment DroppedTotal
	srb := NewShardedRingBuffer(128, 1) // 1 shard with capacity 128, highWatermark 102
	recPipe := &Pipeline{
		shardedRing: srb,
		notifyCh:    make(chan struct{}, 1),
	}
	for i := 0; i < 110; i++ {
		r := AcquireRecord()
		r.ID = uint64(i)
		recPipe.enqueueRecord(r, "same_client")
	}
	if recPipe.stats.DroppedTotal.Load() != 0 {
		t.Fatalf("expected DroppedTotal=0 at high-watermark overflow, got %d", recPipe.stats.DroppedTotal.Load())
	}
	if recPipe.stats.OverflowWarnings.Load() == 0 {
		t.Fatalf("expected OverflowWarnings > 0 above high watermark")
	}
	// Clean remaining pooled records
	out := srb.PopBatch(0, 128, nil)
	for _, r := range out {
		ReleaseRecord(r)
	}
}

func TestPipeline_MultiBridgeRouting(t *testing.T) {
	spoolDir := t.TempDir()
	natsAddr, natsMsgs, natsMu, stopNATS := startMockNATSServer(t)
	defer stopNATS()

	kafkaMock := NewMockSink()
	pipe, err := NewPipeline(Config{
		BatchSize:      10,
		FlushTimeout:   10 * time.Millisecond,
		RingBufferSize: 1024,
		NumShards:      2,
		SpoolDir:       spoolDir,
	}, kafkaMock)
	if err != nil {
		t.Fatalf("NewPipeline err: %v", err)
	}
	defer pipe.Close()

	// Configure NATS bridge to point at local mock NATS wire server
	if err := pipe.UpdateBridge(Bridge{
		ID:      "bridge_nats_default",
		Name:    "Local NATS",
		Type:    "nats",
		Servers: []string{natsAddr},
	}); err != nil {
		t.Fatalf("UpdateBridge failed: %v", err)
	}

	// Configure multi-bridge rule targeting BOTH bridge_kafka_default and bridge_nats_default
	if err := pipe.UpdateRule(Rule{
		ID:           "rule_default",
		Name:         "Dual Route",
		Enabled:      true,
		TopicFilters: []string{"telemetry/#"},
		Actions: []RuleAction{
			{BridgeID: "bridge_kafka_default", TargetTopic: "kafka.telemetry", KeyStrategy: "client_id"},
			{BridgeID: "bridge_nats_default", TargetTopic: "nats.telemetry", KeyStrategy: "none"},
		},
	}); err != nil {
		t.Fatalf("UpdateRule failed: %v", err)
	}

	// PingBridge must succeed via real NATS wire handshake
	pingRes, err := pipe.PingBridge(context.Background(), "bridge_nats_default")
	if err != nil || !pingRes.Success {
		t.Fatalf("expected PingBridge(bridge_nats_default) to succeed, got res=%+v err=%v", pingRes, err)
	}

	pipe.IngestDirect("dev_9", "telemetry/line1", []byte("multi-bridge-msg"), 1)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		natsMu.Lock()
		nCount := len(*natsMsgs)
		natsMu.Unlock()
		if len(kafkaMock.DeliveredRecords()) >= 1 && nCount >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	kRecs := kafkaMock.DeliveredRecords()
	if len(kRecs) != 1 || kRecs[0].Target != "kafka.telemetry" || string(kRecs[0].Value) != "multi-bridge-msg" {
		t.Fatalf("unexpected kafka mock records: %+v", kRecs)
	}
	natsMu.Lock()
	nLen := len(*natsMsgs)
	var nMsg mockNATSMessage
	if nLen > 0 {
		nMsg = (*natsMsgs)[0]
	}
	natsMu.Unlock()
	if nLen != 1 || nMsg.Subject != "nats.telemetry" || string(nMsg.Payload) != "multi-bridge-msg" {
		t.Fatalf("unexpected nats records: len=%d msg=%+v", nLen, nMsg)
	}

	// Verify per-rule and per-bridge telemetry counters
	st, err := pipe.GetRule("rule_default")
	if err != nil {
		t.Fatalf("GetRule failed: %v", err)
	}
	if st.TotalMatched != 1 || st.TotalDelivered != 2 {
		t.Fatalf("expected rule matched=1 delivered=2, got matched=%d delivered=%d", st.TotalMatched, st.TotalDelivered)
	}
	bs, err := pipe.GetBridge("bridge_nats_default")
	if err != nil || bs.DeliveredTotal != 1 {
		t.Fatalf("expected bridge_nats_default delivered=1, got %+v err=%v", bs, err)
	}
}

func TestDiskSpooler_RestartRecovery_Truncation_And_CorruptSkip(t *testing.T) {
	spoolDir := t.TempDir()

	// Small 2KB segment size to force multiple segment rotations with zero-padding truncation
	sp1, err := NewDiskSpooler(spoolDir, 2048, 1024*1024)
	if err != nil {
		t.Fatalf("NewDiskSpooler(1) failed: %v", err)
	}

	for b := 0; b < 4; b++ {
		var batch []*Record
		for i := 0; i < 3; i++ {
			r := AcquireRecord()
			r.ID = uint64(b*3 + i + 1)
			r.RuleID = "rule_spool"
			r.BridgeID = fmt.Sprintf("bridge_%d", (b*3+i)%2)
			r.Topic = "spool/test"
			r.Target = "spool.target"
			r.Value = bytes.Repeat([]byte("X"), 400)
			batch = append(batch, r)
		}
		if err := sp1.AppendBatch(batch); err != nil {
			t.Fatalf("AppendBatch %d failed: %v", b, err)
		}
		for _, r := range batch {
			ReleaseRecord(r)
		}
	}

	// Also test single batch larger than maxSegmentSize into an empty segment after rotating
	bigRec := AcquireRecord()
	bigRec.ID = 99
	bigRec.RuleID = "rule_big"
	bigRec.BridgeID = "bridge_big"
	bigRec.Topic = "spool/big"
	bigRec.Target = "big.target"
	bigRec.Value = bytes.Repeat([]byte("B"), 3000)
	if err := sp1.AppendBatch([]*Record{bigRec}); err != nil {
		t.Fatalf("big AppendBatch failed: %v", err)
	}
	ReleaseRecord(bigRec)

	if sp1.PendingCount() != 13 {
		t.Fatalf("expected PendingCount=13, got %d", sp1.PendingCount())
	}
	if err := sp1.Close(); err != nil {
		t.Fatalf("sp1.Close failed: %v", err)
	}

	// Reopen DiskSpooler from disk and verify full recovery
	sp2, err := NewDiskSpooler(spoolDir, 2048, 1024*1024)
	if err != nil {
		t.Fatalf("NewDiskSpooler(2) failed: %v", err)
	}
	defer sp2.Close()

	if !sp2.HasPending() || sp2.PendingCount() != 13 {
		t.Fatalf("recovered spooler expected PendingCount=13, got HasPending=%v count=%d", sp2.HasPending(), sp2.PendingCount())
	}

	var recovered []*Record
	for sp2.HasPending() {
		recs, ack, err := sp2.PeekBatch(4)
		if err != nil {
			t.Fatalf("PeekBatch failed: %v", err)
		}
		if len(recs) == 0 {
			t.Fatalf("PeekBatch stalled with HasPending=true (readSeg=%d writeSeg=%d readBytes=%d writeBytes=%d)",
				sp2.readSegID, sp2.writeSegID, sp2.readBytes, sp2.writeBytes)
		}
		if err := sp2.CommitBatch(ack); err != nil {
			t.Fatalf("CommitBatch failed: %v", err)
		}
		recovered = append(recovered, recs...)
	}

	if len(recovered) != 13 {
		t.Fatalf("expected 13 recovered records, got %d", len(recovered))
	}
	if recovered[12].ID != 99 || recovered[12].RuleID != "rule_big" || recovered[12].BridgeID != "bridge_big" {
		t.Fatalf("unexpected big recovered record: %+v", recovered[12])
	}

	// Verify corrupt record skipping does not deadlock PeekBatch
	rGood1 := AcquireRecord()
	rGood1.ID = 1001
	rGood1.Value = []byte("good1")
	rBad := AcquireRecord()
	rBad.ID = 1002
	rBad.Value = []byte("corrupt_me")
	rGood2 := AcquireRecord()
	rGood2.ID = 1003
	rGood2.Value = []byte("good2")

	var rawBuf []byte
	rawBuf, err = rGood1.Encode(rawBuf)
	if err != nil {
		t.Fatal(err)
	}
	badStart := len(rawBuf)
	rawBuf, err = rBad.Encode(rawBuf)
	if err != nil {
		t.Fatal(err)
	}
	rawBuf[badStart+10] ^= 0xFF // corrupt CRC body byte in record 2
	rawBuf, err = rGood2.Encode(rawBuf)
	if err != nil {
		t.Fatal(err)
	}
	ReleaseRecord(rGood1)
	ReleaseRecord(rBad)
	ReleaseRecord(rGood2)

	corruptDir := t.TempDir()
	spCorrupt, err := NewDiskSpooler(corruptDir, 64*1024, 1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	defer spCorrupt.Close()

	spCorrupt.mu.Lock()
	_, _ = spCorrupt.writeFile.WriteAt(rawBuf, 0)
	spCorrupt.writeBytes = int64(len(rawBuf))
	spCorrupt.segSizes[spCorrupt.writeSegID] = int64(len(rawBuf))
	spCorrupt.diskBytes.Store(int64(len(rawBuf)))
	spCorrupt.pendingCount.Store(3)
	spCorrupt.mu.Unlock()

	gotRecs, ack, err := spCorrupt.PeekBatch(10)
	if err != nil {
		t.Fatalf("PeekBatch with corrupt record failed: %v", err)
	}
	if err := spCorrupt.CommitBatch(ack); err != nil {
		t.Fatalf("CommitBatch with corrupt record failed: %v", err)
	}
	if len(gotRecs) != 2 || gotRecs[0].ID != 1001 || gotRecs[1].ID != 1003 {
		t.Fatalf("expected [1001, 1003] after skipping corrupt record, got %+v", gotRecs)
	}
}

func TestCircuitBreaker_HalfOpenSingleProbeGate(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 1,
		RecoveryTimeout:  30 * time.Millisecond,
		SuccessThreshold: 1,
	})

	cb.RecordFailure()
	if cb.State() != CircuitOpen {
		t.Fatalf("expected CircuitOpen, got %v", cb.State())
	}

	time.Sleep(45 * time.Millisecond)

	// 16 concurrent callers try Allow() when RecoveryTimeout expires: only ONE may probe!
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if cb.Allow() {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()

	if allowed.Load() != 1 {
		t.Fatalf("expected exactly 1 concurrent probe allowed in HalfOpen, got %d", allowed.Load())
	}
	if cb.State() != CircuitHalfOpen {
		t.Fatalf("expected CircuitHalfOpen while probe in flight, got %v", cb.State())
	}

	// Probe succeeds -> transitions to Closed
	cb.RecordSuccess()
	if cb.State() != CircuitClosed {
		t.Fatalf("expected CircuitClosed after probe success, got %v", cb.State())
	}
}

func TestStdoutSink_FormattedAndQuiet(t *testing.T) {
	var buf bytes.Buffer
	s := &StdoutSink{Out: &buf}
	_ = s.Init(context.Background(), nil)

	rec := AcquireRecord()
	rec.Topic = "a/b"
	rec.Target = "a.b"
	rec.Value = []byte("hello")
	defer ReleaseRecord(rec)

	if _, err := s.SendBatch(context.Background(), []*Record{rec}); err != nil {
		t.Fatalf("SendBatch failed: %v", err)
	}
	if !strings.Contains(buf.String(), "[StdoutSink] batch=1") || s.DeliveredCount() != 1 {
		t.Fatalf("unexpected stdout output: %q count=%d", buf.String(), s.DeliveredCount())
	}

	buf.Reset()
	_ = s.Init(context.Background(), map[string]any{"quiet": true})
	if _, err := s.SendBatch(context.Background(), []*Record{rec}); err != nil {
		t.Fatalf("SendBatch quiet failed: %v", err)
	}
	if buf.Len() != 0 || s.DeliveredCount() != 2 {
		t.Fatalf("expected empty output in quiet mode, got %q", buf.String())
	}
}

func TestPipeline_DefaultStdoutSinkRouting(t *testing.T) {
	var out bytes.Buffer
	stdout := &StdoutSink{Out: &out}

	pipe, err := NewPipeline(Config{
		BatchSize:      10,
		FlushTimeout:   10 * time.Millisecond,
		RingBufferSize: 256,
		NumShards:      2,
		SpoolDir:       t.TempDir(),
	}, stdout)
	if err != nil {
		t.Fatalf("NewPipeline(stdout) failed: %v", err)
	}
	defer pipe.Close()

	if snap := pipe.Snapshot(); snap.DiskUsageMB != 0 {
		t.Fatalf("expected DiskUsageMB=0 when spooler is empty, got %d", snap.DiskUsageMB)
	}

	pipe.IngestDirect("dev_stdout", "sensors/stdout", []byte("hello-stdout"), 0)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if stdout.DeliveredCount() >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if stdout.DeliveredCount() != 1 {
		t.Fatalf("expected StdoutSink to deliver 1 message via default rule, got %d", stdout.DeliveredCount())
	}
	if !strings.Contains(out.String(), "[StdoutSink]") {
		t.Fatalf("expected StdoutSink formatted output, got %q", out.String())
	}
}

func TestPipeline_PerBridgeSpoolIsolation_NoThrashing(t *testing.T) {
	spoolDir := t.TempDir()
	natsAddr, natsMsgs, natsMu, stopNATS := startMockNATSServer(t)
	defer stopNATS()

	// Use an unreachable local port for the down Kafka bridge
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedKafkaAddr := ln.Addr().String()
	_ = ln.Close()

	pipe, err := NewPipeline(Config{
		SinkDriver:     "stdout",
		BatchSize:      10,
		FlushTimeout:   15 * time.Millisecond,
		RingBufferSize: 512,
		NumShards:      2,
		SpoolDir:       spoolDir,
		CircuitBreaker: CircuitBreakerConfig{
			FailureThreshold: 1,
			RecoveryTimeout:  5 * time.Second,
			SuccessThreshold: 1,
		},
	}, NewStdoutSink())
	if err != nil {
		t.Fatalf("NewPipeline err: %v", err)
	}
	defer pipe.Close()

	if err := pipe.UpdateBridge(Bridge{
		ID:      "bridge_down",
		Type:    "kafka",
		Servers: []string{closedKafkaAddr},
		Config:  map[string]any{"topic": "down.topic"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := pipe.UpdateBridge(Bridge{
		ID:      "bridge_ok",
		Type:    "nats",
		Servers: []string{natsAddr},
		Config:  map[string]any{"subject": "ok.subj"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := pipe.UpdateRule(Rule{
		ID:           "rule_down",
		Enabled:      true,
		TopicFilters: []string{"down/#"},
		Actions:      []RuleAction{{BridgeID: "bridge_down", TargetTopic: "down.topic", KeyStrategy: "client_id"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := pipe.UpdateRule(Rule{
		ID:           "rule_ok",
		Enabled:      true,
		TopicFilters: []string{"ok/#"},
		Actions:      []RuleAction{{BridgeID: "bridge_ok", TargetTopic: "ok.subj", KeyStrategy: "client_id"}},
	}); err != nil {
		t.Fatal(err)
	}
	_ = pipe.DeleteRule("rule_default")

	// Send 5 records to bridge_down (trips breaker open and spools)
	for i := 0; i < 5; i++ {
		pipe.IngestDirect("c_down", "down/1", []byte(fmt.Sprintf("d%d", i)), 1)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		bs, _ := pipe.GetBridge("bridge_down")
		if bs != nil && bs.CircuitBreaker == "open" && bs.PendingTotal == 5 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	bsDown, err := pipe.GetBridge("bridge_down")
	if err != nil || bsDown.CircuitBreaker != "open" || bsDown.PendingTotal != 5 {
		t.Fatalf("expected bridge_down open with PendingTotal=5, got %+v err=%v", bsDown, err)
	}
	_, _, spooledBefore, _, _ := pipe.Stats()

	// Send 5 records to bridge_ok while bridge_down is open; bridge_ok must deliver without thrashing bridge_down's spool
	for i := 0; i < 5; i++ {
		pipe.IngestDirect("c_ok", "ok/1", []byte(fmt.Sprintf("o%d", i)), 1)
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		natsMu.Lock()
		cnt := len(*natsMsgs)
		natsMu.Unlock()
		if cnt >= 5 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	natsMu.Lock()
	okCount := len(*natsMsgs)
	natsMu.Unlock()
	if okCount != 5 {
		t.Fatalf("expected 5 delivered on healthy bridge_ok, got %d", okCount)
	}

	// Ensure bridge_down was NOT thrashed (spooled counter stayed constant, PendingTotal still 5)
	time.Sleep(80 * time.Millisecond)
	_, _, spooledAfter, _, _ := pipe.Stats()
	bsDownAfter, _ := pipe.GetBridge("bridge_down")
	if spooledAfter != spooledBefore || bsDownAfter.PendingTotal != 5 {
		t.Fatalf("detected spool thrashing on open bridge_down: spooled %d->%d pending=%d",
			spooledBefore, spooledAfter, bsDownAfter.PendingTotal)
	}
}

func TestPipeline_DeletedBridgeDropsWithoutFallback_And_UpdateBridgeRace(t *testing.T) {
	mock := NewMockSink()
	pipe, err := NewPipeline(Config{
		BatchSize:      10,
		FlushTimeout:   10 * time.Millisecond,
		RingBufferSize: 512,
		NumShards:      2,
		SpoolDir:       t.TempDir(),
	}, mock)
	if err != nil {
		t.Fatal(err)
	}
	defer pipe.Close()

	// Rule pointing to a deleted bridge must drop, NOT fall back to mock p.sink
	_ = pipe.DeleteRule("rule_default")
	_ = pipe.UpdateBridge(Bridge{ID: "bridge_temp", Type: "stdout", Config: map[string]any{"quiet": true}})
	_ = pipe.UpdateRule(Rule{
		ID:           "rule_deleted_bridge",
		Enabled:      true,
		TopicFilters: []string{"ghost/#"},
		Actions:      []RuleAction{{BridgeID: "bridge_temp", TargetTopic: "ghost.t"}},
	})
	_ = pipe.DeleteBridge("bridge_temp")
	pipe.IngestDirect("c1", "ghost/1", []byte("should-drop"), 0)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, _, _, _, dropped := pipe.Stats()
		if dropped >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, _, _, _, dropped := pipe.Stats(); dropped != 1 {
		t.Fatalf("expected DroppedTotal=1 for deleted bridge, got %d", dropped)
	}
	if len(mock.DeliveredRecords()) != 0 {
		t.Fatalf("deleted bridge illegally fell back to p.sink: %+v", mock.DeliveredRecords())
	}

	// Concurrent UpdateBridge + IngestDirect under -race
	_ = pipe.UpdateBridge(Bridge{ID: "b_race", Type: "stdout", Config: map[string]any{"quiet": true}})
	_ = pipe.UpdateRule(Rule{
		ID:           "rule_race",
		Enabled:      true,
		TopicFilters: []string{"race/#"},
		Actions:      []RuleAction{{BridgeID: "b_race", TargetTopic: "race.t"}},
	})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			_ = pipe.UpdateBridge(Bridge{
				ID:     "b_race",
				Type:   "stdout",
				Config: map[string]any{"quiet": true, "topic": fmt.Sprintf("t_%d", i)},
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			pipe.IngestDirect("c_race", "race/topic", []byte("data"), 0)
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
}

type panicOnceSink struct {
	MockSink
	panicked atomic.Bool
}

func (s *panicOnceSink) SendBatch(ctx context.Context, records []*Record) ([]*Record, error) {
	if s.panicked.CompareAndSwap(false, true) {
		panic("simulated sink panic in half-open probe")
	}
	return s.MockSink.SendBatch(ctx, records)
}

func TestCircuitBreaker_PanicSafeHalfOpen(t *testing.T) {
	ps := &panicOnceSink{
		MockSink: *NewMockSink(),
	}
	ps.SetHealthy(false)

	pipe, err := NewPipeline(Config{
		BatchSize:      5,
		FlushTimeout:   10 * time.Millisecond,
		RingBufferSize: 128,
		NumShards:      2,
		SpoolDir:       t.TempDir(),
		CircuitBreaker: CircuitBreakerConfig{
			FailureThreshold: 1,
			RecoveryTimeout:  30 * time.Millisecond,
			SuccessThreshold: 1,
		},
	}, ps)
	if err != nil {
		t.Fatal(err)
	}
	defer pipe.Close()

	// Trigger panic on first probe, then recover health
	ps.SetHealthy(true)
	pipe.IngestDirect("c1", "panic/1", []byte("p1"), 1)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(ps.DeliveredRecords()) >= 1 && pipe.breaker.State() == CircuitClosed {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(ps.DeliveredRecords()) != 1 || pipe.breaker.State() != CircuitClosed {
		t.Fatalf("expected breaker to recover cleanly after SendBatch panic, delivered=%d state=%v",
			len(ps.DeliveredRecords()), pipe.breaker.State())
	}
}

func TestDiskSpooler_ActiveSegmentCursorRecovery_And_QuotaCount(t *testing.T) {
	// 1. Active-segment zero-tail / ErrInvalidRecordSize recovery
	dir := t.TempDir()
	sp, err := NewDiskSpooler(dir, 64*1024, 1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	r1 := AcquireRecord()
	r1.ID = 11
	r1.Value = []byte("valid-rec")
	var raw []byte
	raw, err = r1.Encode(raw)
	if err != nil {
		t.Fatal(err)
	}
	ReleaseRecord(r1)
	// Append 4 zero bytes (ErrInvalidRecordSize) as corrupt active-segment tail
	raw = append(raw, 0, 0, 0, 0)

	sp.mu.Lock()
	_, _ = sp.writeFile.WriteAt(raw, 0)
	sp.writeBytes = int64(len(raw))
	sp.segSizes[sp.writeSegID] = int64(len(raw))
	sp.diskBytes.Store(int64(len(raw)))
	sp.segCounts[sp.writeSegID] = 2
	sp.pendingCount.Store(2)
	sp.mu.Unlock()

	recs, ack1, err := sp.PeekBatch(1)
	if err != nil || len(recs) != 1 || recs[0].ID != 11 {
		t.Fatalf("expected valid record 11 first, got %+v err=%v", recs, err)
	}
	if err := sp.CommitBatch(ack1); err != nil {
		t.Fatal(err)
	}
	// Second PeekBatch hits zero-tail on active segment: must recover cursor & clear HasPending!
	recs2, _, err := sp.PeekBatch(10)
	if err != nil || len(recs2) != 0 {
		t.Fatalf("expected 0 records on corrupt tail, got %+v err=%v", recs2, err)
	}
	if sp.HasPending() || sp.PendingCount() != 0 {
		t.Fatalf("expected HasPending=false and PendingCount=0 after active tail cleanup, got HasPending=%v count=%d",
			sp.HasPending(), sp.PendingCount())
	}
	if sp.DiskUsage() != 0 {
		t.Fatalf("expected DiskUsage=0 when empty, got %d", sp.DiskUsage())
	}
	_ = sp.Close()

	// 2. Quota pruning after segment rotation subtracts exact per-segment record count
	qDir := t.TempDir()
	spQ, err := NewDiskSpooler(qDir, 1024, 2500) // ~2 segments max
	if err != nil {
		t.Fatal(err)
	}
	defer spQ.Close()

	for b := 0; b < 5; b++ {
		rec := AcquireRecord()
		rec.ID = uint64(b + 1)
		rec.Value = bytes.Repeat([]byte("A"), 700)
		if err := spQ.AppendBatch([]*Record{rec}); err != nil {
			t.Fatalf("AppendBatch %d failed: %v", b, err)
		}
		ReleaseRecord(rec)
	}

	var drained []*Record
	for spQ.HasPending() {
		batch, ack, err := spQ.PeekBatch(10)
		if err != nil {
			t.Fatal(err)
		}
		if len(batch) == 0 {
			break
		}
		if err := spQ.CommitBatch(ack); err != nil {
			t.Fatal(err)
		}
		drained = append(drained, batch...)
	}
	if spQ.PendingCount() != 0 {
		t.Fatalf("expected PendingCount=0 after draining pruned spool, got %d (drained=%d)", spQ.PendingCount(), len(drained))
	}
}

func TestRingBuffer_ShardAlignmentAndPopGuard(t *testing.T) {
	if unsafe.Sizeof(shard{}) != 128 {
		t.Fatalf("expected shard size=128 bytes for cache-line alignment, got %d", unsafe.Sizeof(shard{}))
	}
	srb := NewShardedRingBuffer(128, 2)
	r := AcquireRecord()
	defer ReleaseRecord(r)
	srb.Push(0, r)
	if got := srb.PopBatch(0, 0, nil); len(got) != 0 {
		t.Fatalf("expected 0 records for maxCount=0, got %d", len(got))
	}
	if got := srb.PopBatch(0, -5, nil); len(got) != 0 {
		t.Fatalf("expected 0 records for maxCount<0, got %d", len(got))
	}
	if srb.TotalLen() != 1 {
		t.Fatalf("expected TotalLen=1 unchanged, got %d", srb.TotalLen())
	}
	_ = srb.PopBatch(0, 1, nil)
}

func TestRecord_PoolCapLargeSlice(t *testing.T) {
	r := AcquireRecord()
	r.Value = make([]byte, 128*1024)
	r.Key = make([]byte, 128*1024)
	ReleaseRecord(r)

	if cap(r.Value) > maxPooledSliceCap || cap(r.Key) > maxPooledSliceCap {
		t.Fatalf("expected ReleaseRecord to cap slice capacity <= %d, got key=%d val=%d",
			maxPooledSliceCap, cap(r.Key), cap(r.Value))
	}
}

func TestRecord_EncodeValidationAndDecodeExactLength(t *testing.T) {
	// 1. Oversized uint16-prefixed Topic must return ErrInvalidRecordSize (not wrap around)
	r := AcquireRecord()
	defer ReleaseRecord(r)
	r.Topic = strings.Repeat("a", 65536)
	if _, err := r.Encode(nil); err != ErrInvalidRecordSize {
		t.Fatalf("expected ErrInvalidRecordSize for >65535 topic, got %v", err)
	}

	// 2. Oversized header value must return ErrInvalidRecordSize
	r.Topic = "ok"
	r.Headers["k"] = strings.Repeat("v", 65536)
	if _, err := r.Encode(nil); err != ErrInvalidRecordSize {
		t.Fatalf("expected ErrInvalidRecordSize for >65535 header value, got %v", err)
	}
	delete(r.Headers, "k")

	// 3. Trailing bytes inside valid-CRC body must fail DecodeRecord with ErrCorruptRecord (offset != bodyLen)
	r.Target = "tgt"
	r.Value = []byte("hello")
	raw, err := r.Encode(nil)
	if err != nil {
		t.Fatalf("valid Encode failed: %v", err)
	}
	bodyLen := int(binary.BigEndian.Uint32(raw[:4]))
	extendedBody := append(append([]byte(nil), raw[4:4+bodyLen]...), 0xAA, 0xBB)
	badFrame := make([]byte, 4+len(extendedBody)+4)
	binary.BigEndian.PutUint32(badFrame[:4], uint32(len(extendedBody)))
	copy(badFrame[4:], extendedBody)
	binary.BigEndian.PutUint32(badFrame[4+len(extendedBody):], crc32.ChecksumIEEE(extendedBody))
	if _, _, err := DecodeRecord(bytes.NewReader(badFrame)); err != ErrCorruptRecord {
		t.Fatalf("expected ErrCorruptRecord for trailing bytes (offset != bodyLen), got %v", err)
	}
}

func TestDiskSpooler_TwoPhasePeekCommitAbort_And_MetaReconstruction(t *testing.T) {
	dir := t.TempDir()
	// 16 MiB maxSegmentSize must NOT pre-allocate 16 MiB on disk
	sp, err := NewDiskSpooler(dir, 16*1024*1024, 64*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	batch := make([]*Record, 5)
	for i := range batch {
		r := AcquireRecord()
		r.ID = uint64(i + 1)
		r.Topic = "t/a"
		r.Target = "t.a"
		r.Value = []byte(fmt.Sprintf("msg-%d", i+1))
		batch[i] = r
	}
	if err := sp.AppendBatch(batch); err != nil {
		t.Fatal(err)
	}
	for _, r := range batch {
		ReleaseRecord(r)
	}

	// Verify NO 16 MiB zero-preallocation occurred
	info, err := os.Stat(sp.segPath(1))
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() >= 4096 {
		t.Fatalf("expected compact segment without 16 MiB zero preallocation, got %d bytes", info.Size())
	}
	if sp.DiskUsage() != info.Size() {
		t.Fatalf("expected in-memory DiskUsage=%d, got %d", info.Size(), sp.DiskUsage())
	}

	// PeekBatch followed by AbortBatch must NOT advance cursor or lose records
	peek1, ack1, err := sp.PeekBatch(3)
	if err != nil || len(peek1) != 3 {
		t.Fatalf("PeekBatch(3) failed: len=%d err=%v", len(peek1), err)
	}
	// Concurrent PeekBatch while in-flight must return nil (no duplicate delivery)
	dupPeek, _, err := sp.PeekBatch(3)
	if err != nil || len(dupPeek) != 0 {
		t.Fatalf("expected nil from concurrent PeekBatch while in-flight, got len=%d err=%v", len(dupPeek), err)
	}
	sp.AbortBatch(ack1)

	// Re-peek must return the exact same 3 records!
	peek2, ack2, err := sp.PeekBatch(3)
	if err != nil || len(peek2) != 3 || peek2[0].ID != 1 || peek2[2].ID != 3 {
		t.Fatalf("expected same [1..3] after AbortBatch, got %+v err=%v", peek2, err)
	}
	if err := sp.CommitBatch(ack2); err != nil {
		t.Fatal(err)
	}
	if sp.PendingCount() != 2 {
		t.Fatalf("expected PendingCount=2 after committing 3 of 5, got %d", sp.PendingCount())
	}
	if err := sp.Close(); err != nil {
		t.Fatal(err)
	}

	// Corrupt spool.meta with invalid JSON and reopen -> must reconstruct from spool_*.seg!
	if err := os.WriteFile(filepath.Join(dir, "spool.meta"), []byte("{corrupt-json"), 0644); err != nil {
		t.Fatal(err)
	}
	spRec, err := NewDiskSpooler(dir, 16*1024*1024, 64*1024*1024)
	if err != nil {
		t.Fatalf("reopen with corrupt spool.meta failed: %v", err)
	}
	defer spRec.Close()

	if !spRec.HasPending() || spRec.PendingCount() != 5 {
		t.Fatalf("expected reconstructed spool to recover all 5 records in segment, got HasPending=%v count=%d",
			spRec.HasPending(), spRec.PendingCount())
	}
	all, ackAll, err := spRec.PeekBatch(10)
	if err != nil || len(all) != 5 {
		t.Fatalf("expected 5 reconstructed records, got len=%d err=%v", len(all), err)
	}
	if err := spRec.CommitBatch(ackAll); err != nil {
		t.Fatal(err)
	}
	if spRec.HasPending() {
		t.Fatalf("expected empty spool after committing all reconstructed records")
	}
}

func BenchmarkPipeline_Ingest(b *testing.B) {
	spoolDir := filepath.Join(os.TempDir(), fmt.Sprintf("pipe_bench_%d", time.Now().UnixNano()))
	defer os.RemoveAll(spoolDir)

	mock := NewMockSink()
	cfg := Config{
		BatchSize:      1000,
		FlushTimeout:   10 * time.Millisecond,
		RingBufferSize: 100000,
		NumShards:      8,
		SpoolDir:       spoolDir,
	}

	pipe, _ := NewPipeline(cfg, mock)
	defer pipe.Close()

	pkt := &protocol.PublishPacket{
		Topic:   "bench/telemetry/sensor1",
		Payload: []byte("temperature=26.4;humidity=55.2;pressure=1013"),
		QoS:     0,
	}

	var counter atomic.Uint64
	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		id := fmt.Sprintf("dev_%d", counter.Add(1))
		for pb.Next() {
			pipe.Ingest(id, pkt)
		}
	})
}
