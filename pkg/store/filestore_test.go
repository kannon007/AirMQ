package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

func TestFileStore_RetainedSessionOfflineAndRestartRecovery(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "airmq_data")

	s, err := NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore failed: %v", err)
	}

	// 1. Retained with full MQTT 5.0 properties including SubscriptionIdentifiers
	exp := uint32(120)
	subID := 42
	retMsg := &protocol.PublishPacket{
		Topic:   "factory/line1/temp",
		Payload: []byte(`{"temp":73.5}`),
		QoS:     1,
		Retain:  true,
		Properties: &protocol.Properties{
			ContentType:             "application/json",
			ResponseTopic:           "factory/line1/resp",
			CorrelationData:         []byte{0xAA, 0xBB},
			MessageExpiryInterval:   &exp,
			SubscriptionIdentifier:  &subID,
			SubscriptionIdentifiers: []int{42, 99},
			UserProperties:          []protocol.UserPropertyEntry{{Key: "env", Value: "prod"}},
		},
	}
	if err := s.SetRetained(retMsg.Topic, retMsg); err != nil {
		t.Fatalf("SetRetained failed: %v", err)
	}

	// 2. Session with Subscriptions, Inflight, and QoS2Inflight
	sess := &PersistedSession{
		ClientID:       "dev-01",
		CleanSession:   false,
		ExpiryInterval: 3600,
		DisconnectedAt: time.Now().Unix(),
		Subscriptions: map[string]PersistedSub{
			"cmd/dev-01/#": {QoS: 2, NoLocal: true, RetainAsPublished: true, RetainHandling: 1, SubscriptionID: 7},
		},
		Inflight: []PersistedInflight{
			{
				PacketID: 12,
				State:    1,
				Message: StoredMessage{
					Topic:      "cmd/dev-01/reboot",
					Payload:    []byte("now"),
					QoS:        2,
					PacketID:   12,
					Properties: &protocol.Properties{SubscriptionIdentifiers: []int{7}},
					SavedAt:    time.Now().Unix(),
				},
			},
		},
		QoS2Inflight: []uint16{100, 101},
	}
	if err := s.SaveSession(sess); err != nil {
		t.Fatalf("SaveSession failed: %v", err)
	}

	// 3. Store 10 offline messages, pop 4 before restart
	for i := 0; i < 10; i++ {
		if err := s.StoreOffline("dev-01", &protocol.PublishPacket{
			Topic:   "cmd/dev-01/job",
			Payload: []byte(fmt.Sprintf("job-%d", i)),
			QoS:     1,
			Properties: &protocol.Properties{
				SubscriptionIdentifiers: []int{7, 8},
			},
		}); err != nil {
			t.Fatalf("StoreOffline %d failed: %v", i, err)
		}
	}

	b1, hasMore, err := s.FetchOfflineBatch("dev-01", 4)
	if err != nil {
		t.Fatalf("FetchOfflineBatch failed: %v", err)
	}
	if len(b1) != 4 || !hasMore {
		t.Fatalf("expected 4 msgs and hasMore=true, got len=%d hasMore=%v", len(b1), hasMore)
	}
	if string(b1[0].Payload) != "job-0" || string(b1[3].Payload) != "job-3" {
		t.Fatalf("unexpected FIFO order: %q..%q", b1[0].Payload, b1[3].Payload)
	}
	if b1[0].Properties == nil || len(b1[0].Properties.SubscriptionIdentifiers) != 2 {
		t.Fatalf("SubscriptionIdentifiers lost: %+v", b1[0].Properties)
	}

	// Close (twice to verify idempotency) and reopen
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Second Close failed: %v", err)
	}

	s2, err := NewFileStore(dir)
	if err != nil {
		t.Fatalf("Reopen NewFileStore failed: %v", err)
	}
	defer s2.Close()

	// Verify retained recovered
	gotRet, err := s2.GetRetained("factory/line1/temp")
	if err != nil || gotRet == nil {
		t.Fatalf("GetRetained after reopen failed: %v", err)
	}
	if gotRet.Properties == nil || gotRet.Properties.ContentType != "application/json" ||
		len(gotRet.Properties.SubscriptionIdentifiers) != 2 || gotRet.Properties.SubscriptionIdentifiers[1] != 99 {
		t.Fatalf("Retained properties corrupted after reopen: %+v", gotRet.Properties)
	}

	// Verify session recovered
	sessions, err := s2.LoadAllSessions()
	if err != nil || len(sessions) != 1 {
		t.Fatalf("LoadAllSessions expected 1, got %d err=%v", len(sessions), err)
	}
	if len(sessions[0].Inflight) != 1 || sessions[0].Inflight[0].PacketID != 12 || len(sessions[0].QoS2Inflight) != 2 {
		t.Fatalf("Session inflight/QoS2 not preserved: %+v", sessions[0])
	}

	// Verify ONLY the remaining 6 offline messages are returned (job-0..3 must NOT redeliver!)
	rem, err := s2.FetchOffline("dev-01")
	if err != nil {
		t.Fatalf("FetchOffline after reopen failed: %v", err)
	}
	if len(rem) != 6 || string(rem[0].Payload) != "job-4" || string(rem[5].Payload) != "job-9" {
		t.Fatalf("expected job-4..job-9 (6 msgs), got len=%d first=%q", len(rem), func() string {
			if len(rem) > 0 {
				return string(rem[0].Payload)
			}
			return ""
		}())
	}
}

func TestFileStore_SegmentRotationReclamationAndTornTailRecovery(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "seg_reclaim")
	s, err := NewFileStoreWithOptions(dir, FileStoreOptions{
		SyncWrites:          true,
		MaxOfflinePerClient: 50,
		SegmentBytes:        2048,
		CompactBytes:        1024,
	})
	if err != nil {
		t.Fatalf("NewFileStoreWithOptions: %v", err)
	}
	if err := s.SaveSession(&PersistedSession{ClientID: "c1", ExpiryInterval: 3600}); err != nil {
		t.Fatalf("SaveSession c1: %v", err)
	}

	payload := make([]byte, 512)
	for i := range payload {
		payload[i] = byte('A' + (i % 26))
	}

	for i := 0; i < 60; i++ {
		if err := s.StoreOffline("c1", &protocol.PublishPacket{
			Topic:   "t/a",
			Payload: payload,
			QoS:     1,
		}); err != nil {
			t.Fatalf("StoreOffline %d: %v", i, err)
		}
		if err := s.SetRetained(fmt.Sprintf("r/%d", i%5), &protocol.PublishPacket{
			Topic:   fmt.Sprintf("r/%d", i%5),
			Payload: []byte("v"),
			Retain:  true,
		}); err != nil {
			t.Fatalf("SetRetained %d: %v", i, err)
		}
	}

	// Because MaxOfflinePerClient=50, FetchOffline must return exactly 50 messages
	msgs, err := s.FetchOffline("c1")
	if err != nil {
		t.Fatalf("FetchOffline: %v", err)
	}
	if len(msgs) != 50 {
		t.Fatalf("expected 50 bounded offline msgs, got %d", len(msgs))
	}

	// Only the active segment should remain on disk; old drained segments must be reclaimed
	segMatches, _ := filepath.Glob(filepath.Join(dir, "off_*.seg"))
	if len(segMatches) != 1 {
		t.Fatalf("expected 1 active segment after full drain, got %d (%v)", len(segMatches), segMatches)
	}

	// Store 1 valid message, close, then append torn garbage bytes to WAL and segment
	if err := s.StoreOffline("c1", &protocol.PublishPacket{Topic: "t/ok", Payload: []byte("good"), QoS: 1}); err != nil {
		t.Fatalf("StoreOffline good: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Corrupt tails of state.wal and active segment
	walF, err := os.OpenFile(filepath.Join(dir, "state.wal"), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open wal for corruption: %v", err)
	}
	_, _ = walF.Write([]byte{0x00, 0x00, 0x00, 0x99, 0xDE, 0xAD, 0xBE})
	_ = walF.Close()

	segF, err := os.OpenFile(segMatches[0], os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open seg for corruption: %v", err)
	}
	_, _ = segF.Write([]byte{0x00, 0x00, 0x01, 0x00, 0x11, 0x22})
	_ = segF.Close()

	// Reopen must recover cleanly and still deliver "good"
	s2, err := NewFileStore(dir)
	if err != nil {
		t.Fatalf("Reopen after torn tail failed: %v", err)
	}
	defer s2.Close()

	got, err := s2.FetchOffline("c1")
	if err != nil || len(got) != 1 || string(got[0].Payload) != "good" {
		t.Fatalf("expected 1 recovered message 'good', got len=%d err=%v", len(got), err)
	}
}

func TestFileStore_ConcurrentRace(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "race_store")
	s, err := NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	defer s.Close()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cid := fmt.Sprintf("client-%d", id)
			for i := 0; i < 50; i++ {
				_ = s.SetRetained(fmt.Sprintf("topic/%d", i%5), &protocol.PublishPacket{
					Topic:   fmt.Sprintf("topic/%d", i%5),
					Payload: []byte("data"),
					Retain:  true,
				})
				_, _ = s.GetRetained(fmt.Sprintf("topic/%d", i%5))
				_ = s.StoreOffline(cid, &protocol.PublishPacket{
					Topic:   "off/t",
					Payload: []byte("msg"),
					QoS:     1,
				})
				if i%10 == 0 {
					_, _, _ = s.FetchOfflineBatch(cid, 5)
				}
				_ = s.SaveSession(&PersistedSession{ClientID: cid, ExpiryInterval: 60})
			}
			_ = s.ClearOffline(cid)
		}(g)
	}
	wg.Wait()
}

func BenchmarkFileStore_StoreAndFetchOffline(b *testing.B) {
	dir := filepath.Join(b.TempDir(), "bench_store")
	s, err := NewFileStore(dir)
	if err != nil {
		b.Fatalf("NewFileStore: %v", err)
	}
	defer s.Close()
	s.SetMaxOfflinePerClient(0)

	pkt := &protocol.PublishPacket{
		Topic:   "sensors/factory/machine-01/temp",
		Payload: make([]byte, 128),
		QoS:     1,
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.StoreOffline("bench-client", pkt)
		if (i+1)%100 == 0 {
			_, _, _ = s.FetchOfflineBatch("bench-client", 100)
		}
	}
}

func TestCodec_CorruptHugeCountNoOOM(t *testing.T) {
	// 1. Corrupt UserProperties count (0xFFFFFFFF) in tiny 12-byte buffer
	var w1 binWriter
	w1.writeByte(1)                  // has properties
	w1.writeUint32(propBitUserProps) // mask
	w1.writeUint32(0xFFFFFFFF)       // huge count
	r1 := binReader{data: w1.buf}
	if _, err := r1.readProperties(); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("expected ErrCorruptRecord for huge UserProperties count, got %v", err)
	}

	// 2. Corrupt SubscriptionIdentifiers count (0x40000001 -> overflows 32-bit int*4)
	var w2 binWriter
	w2.writeByte(1)
	w2.writeUint32(propBitSubIDs)
	w2.writeUint32(0x40000001)
	r2 := binReader{data: w2.buf}
	if _, err := r2.readProperties(); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("expected ErrCorruptRecord for 32-bit overflow SubIDs count, got %v", err)
	}

	// 3. Corrupt PersistedSession subCnt / infCnt / q2Cnt / q2PktCnt in tiny 24-byte frames
	makeSessionPrefix := func() binWriter {
		var w binWriter
		w.writeString("c") // 5 bytes
		w.writeBool(false) // 1
		w.writeUint32(60)  // 4
		w.writeInt64(0)    // 8 (total 18 bytes)
		return w
	}

	// huge subCnt
	wSub := makeSessionPrefix()
	wSub.writeUint32(0x7FFFFFFF)
	rSub := binReader{data: wSub.buf}
	if _, err := rSub.readPersistedSession(); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("expected ErrCorruptRecord for huge subCnt, got %v", err)
	}

	// huge infCnt
	wInf := makeSessionPrefix()
	wInf.writeUint32(0)          // subCnt=0
	wInf.writeUint32(0x3FFFFFFF) // huge infCnt
	rInf := binReader{data: wInf.buf}
	if _, err := rInf.readPersistedSession(); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("expected ErrCorruptRecord for huge infCnt, got %v", err)
	}

	// huge q2Cnt (0x80000001 -> overflows 32-bit *2)
	wQ2 := makeSessionPrefix()
	wQ2.writeUint32(0) // subCnt=0
	wQ2.writeUint32(0) // infCnt=0
	wQ2.writeUint32(0x80000001)
	rQ2 := binReader{data: wQ2.buf}
	if _, err := rQ2.readPersistedSession(); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("expected ErrCorruptRecord for huge q2Cnt, got %v", err)
	}

	// huge q2PktCnt
	wQ2P := makeSessionPrefix()
	wQ2P.writeUint32(0) // subCnt=0
	wQ2P.writeUint32(0) // infCnt=0
	wQ2P.writeUint32(0) // q2Cnt=0
	wQ2P.writeUint32(0xFFFFFFFF)
	rQ2P := binReader{data: wQ2P.buf}
	if _, err := rQ2P.readPersistedSession(); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("expected ErrCorruptRecord for huge q2PktCnt, got %v", err)
	}

	// 4. Corrupt state.snap with huge retCnt must fail cleanly with ErrCorruptRecord
	dir := t.TempDir()
	var snapPayload binWriter
	snapPayload.writeUint32(0x7FFFFFFF) // huge retCnt
	raw := make([]byte, 14+len(snapPayload.buf))
	binary.BigEndian.PutUint32(raw[0:4], fileStoreMagic)
	binary.BigEndian.PutUint16(raw[4:6], fileStoreVersion)
	binary.BigEndian.PutUint32(raw[6:10], uint32(len(snapPayload.buf)))
	binary.BigEndian.PutUint32(raw[10:14], crc32.ChecksumIEEE(snapPayload.buf))
	copy(raw[14:], snapPayload.buf)
	if err := os.WriteFile(filepath.Join(dir, "state.snap"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFileStore(dir); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("expected ErrCorruptRecord for corrupt huge-count snapshot, got %v", err)
	}
}

func TestFileStore_SparseCompactionAndBoundedReadFDCache(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sparse_fd")
	s, err := NewFileStoreWithOptions(dir, FileStoreOptions{
		MaxOfflinePerClient: 10000,
		SegmentBytes:        1024, // tiny segments to force many closed segments
		CompactBytes:        4096,
	})
	if err != nil {
		t.Fatalf("NewFileStoreWithOptions: %v", err)
	}

	// Persist sessions for dormant and active clients
	if err := s.SaveSession(&PersistedSession{ClientID: "dormant", ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSession(&PersistedSession{ClientID: "active", ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}

	// Create 45 segments, each holding 1 dormant message + 4 active messages (so draining active leaves 20% < 25% live!)
	payload := bytes.Repeat([]byte("P"), 160)
	const numRounds = 45
	for round := 0; round < numRounds; round++ {
		if err := s.StoreOffline("dormant", &protocol.PublishPacket{
			Topic:   "t/dormant",
			Payload: []byte(fmt.Sprintf("dormant-%03d", round)),
			QoS:     1,
		}); err != nil {
			t.Fatalf("StoreOffline dormant %d: %v", round, err)
		}
		for j := 0; j < 4; j++ {
			if err := s.StoreOffline("active", &protocol.PublishPacket{
				Topic:   "t/active",
				Payload: payload,
				QoS:     1,
			}); err != nil {
				t.Fatalf("StoreOffline active %d/%d: %v", round, j, err)
			}
		}
	}

	// Verify reading across >32 segments never exceeds maxOpenReadSegs cached FDs
	if _, err := s.FetchOffline("active"); err != nil {
		t.Fatalf("FetchOffline active: %v", err)
	}
	s.mu.RLock()
	openReadFDs := len(s.readSegFiles)
	s.mu.RUnlock()
	if openReadFDs > maxOpenReadSegs {
		t.Fatalf("expected open read FDs <= %d, got %d", maxOpenReadSegs, openReadFDs)
	}

	// Sparse compaction must have consolidated sparse closed segments down drastically
	segMatches, _ := filepath.Glob(filepath.Join(dir, "off_*.seg"))
	if len(segMatches) > 12 {
		t.Fatalf("expected sparse segment compaction to bound segment count, got %d files", len(segMatches))
	}

	// Close and reopen: all 45 dormant messages must survive in strict FIFO order!
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s2, err := NewFileStoreWithOptions(dir, FileStoreOptions{
		MaxOfflinePerClient: 10000,
		SegmentBytes:        1024,
	})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer s2.Close()

	got, err := s2.FetchOffline("dormant")
	if err != nil {
		t.Fatalf("FetchOffline dormant after reopen: %v", err)
	}
	if len(got) != numRounds {
		t.Fatalf("expected %d dormant messages after sparse compaction + restart, got %d", numRounds, len(got))
	}
	for i := 0; i < numRounds; i++ {
		want := fmt.Sprintf("dormant-%03d", i)
		if string(got[i].Payload) != want {
			t.Fatalf("FIFO order broken at %d: got %q want %q", i, got[i].Payload, want)
		}
	}
}

func TestFileStore_GetRetainedConcurrentOverwriteVsExpiryRace(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "retained_race")
	s, err := NewFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Seed an already-expired retained entry
	oneSec := uint32(1)
	s.mu.Lock()
	s.retained["race/topic"] = &StoredMessage{
		Topic:       "race/topic",
		Payload:     []byte("stale"),
		Retain:      true,
		SavedAt:     time.Now().Unix() - 10,
		SavedAtNano: time.Now().Add(-10 * time.Second).UnixNano(),
		Properties:  &protocol.Properties{MessageExpiryInterval: &oneSec},
	}
	stalePtr := s.retained["race/topic"]
	s.mu.Unlock()

	// Overwrite with fresh non-expiring message BEFORE deleteRetainedIfMatch runs for stalePtr
	fresh := &protocol.PublishPacket{
		Topic:   "race/topic",
		Payload: []byte("fresh"),
		Retain:  true,
	}
	if err := s.SetRetained("race/topic", fresh); err != nil {
		t.Fatal(err)
	}

	// Simulate delayed expiry delete for stalePtr — must NOT delete the fresh entry!
	s.deleteRetainedIfMatch("race/topic", stalePtr)

	got, err := s.GetRetained("race/topic")
	if err != nil || got == nil || string(got.Payload) != "fresh" {
		t.Fatalf("TOCTOU bug: stale expiry deleted fresh retained message! got=%+v err=%v", got, err)
	}

	// Also stress concurrent GetRetained + SetRetained under -race
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				if id%2 == 0 {
					_ = s.SetRetained("race/topic", &protocol.PublishPacket{
						Topic:   "race/topic",
						Payload: []byte(fmt.Sprintf("v-%d-%d", id, i)),
						Retain:  true,
					})
				} else {
					_, _ = s.GetRetained("race/topic")
					_, _ = s.GetAllRetainedEntries()
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestFileStore_QoS2PacketsAndRetainedSavedAtAcrossRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "qos2_savedat")
	s, err := NewFileStoreWithOptions(dir, FileStoreOptions{
		SyncWrites:   true,
		CompactBytes: 256, // force snapshot compaction
	})
	if err != nil {
		t.Fatal(err)
	}

	before := time.Now()
	if err := s.SetRetained("meta/temp", &protocol.PublishPacket{
		Topic:   "meta/temp",
		Payload: []byte("22.5"),
		QoS:     1,
		Retain:  true,
	}); err != nil {
		t.Fatal(err)
	}
	after := time.Now()

	sess := &PersistedSession{
		ClientID:       "qos2-client",
		ExpiryInterval: 3600,
		QoS2Inflight:   []uint16{77, 88},
		QoS2Packets: []*protocol.PublishPacket{
			{
				ProtocolLevel: 5,
				QoS:           2,
				Topic:         "orders/create",
				PacketID:      77,
				Payload:       []byte(`{"order":77}`),
				Properties: &protocol.Properties{
					ContentType:    "application/json",
					UserProperties: []protocol.UserPropertyEntry{{Key: "trace", Value: "abc"}},
				},
			},
			{
				ProtocolLevel: 4,
				QoS:           2,
				Topic:         "orders/cancel",
				PacketID:      88,
				Payload:       []byte(`{"order":88}`),
			},
		},
	}
	if err := s.SaveSession(sess); err != nil {
		t.Fatal(err)
	}

	// Verify RetainedMetaStore before restart
	entries, err := s.GetAllRetainedEntries()
	if err != nil || len(entries) != 1 {
		t.Fatalf("GetAllRetainedEntries before restart: len=%d err=%v", len(entries), err)
	}
	savedNano := entries[0].SavedAt.UnixNano()
	if entries[0].SavedAt.Before(before.Truncate(time.Nanosecond)) || entries[0].SavedAt.After(after.Add(time.Second)) {
		t.Fatalf("unexpected SavedAt: %v not in [%v, %v]", entries[0].SavedAt, before, after)
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify both QoS2Packets and exact nanosecond SavedAt survived
	s2, err := NewFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	entries2, err := s2.GetAllRetainedEntries()
	if err != nil || len(entries2) != 1 {
		t.Fatalf("GetAllRetainedEntries after restart: len=%d err=%v", len(entries2), err)
	}
	if entries2[0].SavedAt.UnixNano() != savedNano {
		t.Fatalf("SavedAt UnixNano mismatch across restart: got %d want %d", entries2[0].SavedAt.UnixNano(), savedNano)
	}

	loaded, err := s2.LoadAllSessions()
	if err != nil || len(loaded) != 1 {
		t.Fatalf("LoadAllSessions: len=%d err=%v", len(loaded), err)
	}
	if len(loaded[0].QoS2Packets) != 2 {
		t.Fatalf("expected 2 QoS2Packets across restart, got %d", len(loaded[0].QoS2Packets))
	}
	p0 := loaded[0].QoS2Packets[0]
	if p0.PacketID != 77 || p0.Topic != "orders/create" || string(p0.Payload) != `{"order":77}` ||
		p0.Properties == nil || p0.Properties.ContentType != "application/json" || len(p0.Properties.UserProperties) != 1 {
		t.Fatalf("QoS2Packets[0] corrupted across restart: %+v", p0)
	}
	p1 := loaded[0].QoS2Packets[1]
	if p1.PacketID != 88 || p1.Topic != "orders/cancel" || string(p1.Payload) != `{"order":88}` {
		t.Fatalf("QoS2Packets[1] corrupted across restart: %+v", p1)
	}
}

func TestStore_FetchOfflineBatchLimitZeroParityAndOrphanCleanup(t *testing.T) {
	checkParity := func(t *testing.T, name string, st OfflineBatchStore, ms MessageStore) {
		t.Helper()
		// Empty queue with limit <= 0 -> (nil, false, nil)
		msgs, hasMore, err := st.FetchOfflineBatch("c1", 0)
		if err != nil || len(msgs) != 0 || hasMore {
			t.Fatalf("%s empty limit=0: got msgs=%d hasMore=%v err=%v", name, len(msgs), hasMore, err)
		}

		// Store 2 messages
		_ = ms.StoreOffline("c1", &protocol.PublishPacket{Topic: "t", Payload: []byte("m1"), QoS: 1})
		_ = ms.StoreOffline("c1", &protocol.PublishPacket{Topic: "t", Payload: []byte("m2"), QoS: 1})

		// Non-empty queue with limit <= 0 -> (nil, true, nil) WITHOUT popping
		msgs, hasMore, err = st.FetchOfflineBatch("c1", 0)
		if err != nil || len(msgs) != 0 || !hasMore {
			t.Fatalf("%s non-empty limit=0: got msgs=%d hasMore=%v err=%v", name, len(msgs), hasMore, err)
		}
		msgs, hasMore, err = st.FetchOfflineBatch("c1", -5)
		if err != nil || len(msgs) != 0 || !hasMore {
			t.Fatalf("%s non-empty limit=-5: got msgs=%d hasMore=%v err=%v", name, len(msgs), hasMore, err)
		}

		// Both messages must still be intact
		all, err := ms.FetchOffline("c1")
		if err != nil || len(all) != 2 {
			t.Fatalf("%s FetchOffline after limit<=0 expected 2, got %d err=%v", name, len(all), err)
		}
	}

	mem := NewMemoryStore()
	defer mem.Close()
	checkParity(t, "MemoryStore", mem, mem)

	// Also verify RetainedMetaStore on MemoryStore
	_ = mem.SetRetained("m/1", &protocol.PublishPacket{Topic: "m/1", Payload: []byte("v"), Retain: true})
	if entries, err := mem.GetAllRetainedEntries(); err != nil || len(entries) != 1 || entries[0].SavedAt.IsZero() {
		t.Fatalf("MemoryStore.GetAllRetainedEntries failed: entries=%+v err=%v", entries, err)
	}

	dir := filepath.Join(t.TempDir(), "parity")
	fs, err := NewFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	checkParity(t, "FileStore", fs, fs)

	// Verify orphaned offline queue (no persisted session) is dropped on recover()
	_ = fs.StoreOffline("orphan-client", &protocol.PublishPacket{Topic: "t", Payload: []byte("orphan"), QoS: 1})
	_ = fs.SaveSession(&PersistedSession{ClientID: "valid-client", ExpiryInterval: 60})
	_ = fs.StoreOffline("valid-client", &protocol.PublishPacket{Topic: "t", Payload: []byte("valid"), QoS: 1})
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}

	fs2, err := NewFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer fs2.Close()

	if orphanMsgs, err := fs2.FetchOffline("orphan-client"); err != nil || len(orphanMsgs) != 0 {
		t.Fatalf("expected orphaned offline queue dropped on recover, got len=%d err=%v", len(orphanMsgs), err)
	}
	if validMsgs, err := fs2.FetchOffline("valid-client"); err != nil || len(validMsgs) != 1 || string(validMsgs[0].Payload) != "valid" {
		t.Fatalf("expected valid-client offline queue preserved, got len=%d err=%v", len(validMsgs), err)
	}
}

func TestFileStore_CompactionRenameBackoffPreventsRewriteStorm(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "backoff")
	s, err := NewFileStoreWithOptions(dir, FileStoreOptions{
		CompactBytes: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var renameCalls atomic.Int32
	s.mu.Lock()
	s.renameFunc = func(oldpath, newpath string) error {
		renameCalls.Add(1)
		return errors.New("simulated Windows AV lock")
	}
	s.mu.Unlock()

	// Append 30 WAL records well past CompactBytes (128B) in tight loop
	for i := 0; i < 30; i++ {
		if err := s.SetRetained("k", &protocol.PublishPacket{
			Topic:   "k",
			Payload: bytes.Repeat([]byte("X"), 64),
			Retain:  true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Wait for any in-flight compaction to settle
	s.compactWg.Wait()

	// Backoff must prevent 30 full snapshot rewrites — only 1 attempt should have fired within <100ms!
	if got := renameCalls.Load(); got > 2 {
		t.Fatalf("expected exponential backoff to suppress rewrite storm (<=2 attempts), got %d rename attempts", got)
	}
}

func TestFileStore_SparseCompactionRotationPreservesRelocatedFrames(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sparse-rot")
	// Small segmentBytes so relocating multiple surviving frames forces mid-compaction rotation
	// out of a freshly rotated active segment whose segLive[activeSegID] == 0.
	fs, err := NewFileStoreWithOptions(dir, FileStoreOptions{
		SegmentBytes: 256,
		CompactBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()

	// Persist sessions for clients so offline queues survive reopen.
	for _, cid := range []string{"keep", "drop"} {
		if err := fs.SaveSession(&PersistedSession{ClientID: cid, CleanSession: false}); err != nil {
			t.Fatal(err)
		}
	}

	// Fill segment 1 with 10 small messages: 2 for "keep" (~20% live -> sparse <25%) and 8 for "drop".
	for i := 0; i < 8; i++ {
		if err := fs.StoreOffline("drop", &protocol.PublishPacket{Topic: "t", Payload: bytes.Repeat([]byte("d"), 40), QoS: 1}); err != nil {
			t.Fatal(err)
		}
	}
	// Make segment 1 sparse by draining "drop", then populate enough closed segments (>4)
	// and ensure the active segment starts empty (segLive==0) when sparse compaction runs.
	if err := fs.ClearOffline("drop"); err != nil {
		t.Fatal(err)
	}

	// Create 6 closed segments, each containing 1 "keep" message + 5 "drop" messages.
	for seg := 0; seg < 6; seg++ {
		if err := fs.StoreOffline("keep", &protocol.PublishPacket{
			Topic:   "t/keep",
			Payload: bytes.Repeat([]byte(fmt.Sprintf("%d", seg)), 140),
			QoS:     1,
		}); err != nil {
			t.Fatal(err)
		}
		for j := 0; j < 5; j++ {
			if err := fs.StoreOffline("drop", &protocol.PublishPacket{
				Topic:   "t/drop",
				Payload: bytes.Repeat([]byte("x"), 140),
				QoS:     1,
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Drain all "drop" messages so closed segments become sparse (<25% live), and also drain
	// active segment if any "drop" landed there so segLive[activeSegID] == 0.
	if err := fs.ClearOffline("drop"); err != nil {
		t.Fatal(err)
	}

	// Trigger rotation + maybeCompactSparseSegmentsLocked via a StoreOffline call.
	if err := fs.StoreOffline("keep", &protocol.PublishPacket{
		Topic:   "t/keep",
		Payload: bytes.Repeat([]byte("Z"), 200),
		QoS:     1,
	}); err != nil {
		t.Fatal(err)
	}

	// All 7 "keep" messages must still be readable non-destructively (no unlinked relocated segment).
	fs.mu.Lock()
	keepRefs := append([]offlineRef(nil), fs.offline["keep"]...)
	if len(keepRefs) != 7 {
		fs.mu.Unlock()
		t.Fatalf("expected 7 keep refs in memory after sparse compaction rotation, got %d", len(keepRefs))
	}
	for i, ref := range keepRefs {
		if _, err := fs.readOfflineRefLocked(ref); err != nil {
			fs.mu.Unlock()
			t.Fatalf("readOfflineRefLocked[%d] (seg=%d off=%d) failed: %v", i, ref.segID, ref.offset, err)
		}
	}
	fs.mu.Unlock()

	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify durability across restart via FetchOffline.
	fs2, err := NewFileStoreWithOptions(dir, FileStoreOptions{SegmentBytes: 256})
	if err != nil {
		t.Fatalf("reopen after sparse compaction failed: %v", err)
	}
	defer fs2.Close()

	msgs2, err := fs2.FetchOffline("keep")
	if err != nil {
		t.Fatalf("FetchOffline after reopen failed: %v", err)
	}
	if len(msgs2) != 7 {
		t.Fatalf("expected 7 keep messages after reopen, got %d", len(msgs2))
	}
}

func TestFileStore_LargeSnapshotExceeding16MiBRecovers(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "large-snap")
	fs, err := NewFileStoreWithOptions(dir, FileStoreOptions{
		CompactBytes: 1 << 30, // trigger manually via runCompaction
	})
	if err != nil {
		t.Fatal(err)
	}

	// Write 17 x 1 MiB retained messages (> MaxStoreFrameBytes = 16 MiB total snapshot).
	payload := bytes.Repeat([]byte("A"), 1024*1024)
	for i := 0; i < 17; i++ {
		topic := fmt.Sprintf("large/retained/%02d", i)
		if err := fs.SetRetained(topic, &protocol.PublishPacket{
			Topic:   topic,
			Payload: payload,
			Retain:  true,
		}); err != nil {
			t.Fatalf("SetRetained %d failed: %v", i, err)
		}
	}

	// Trigger compaction by lowering compactBytes and writing one more record.
	fs.mu.Lock()
	fs.compactBytes = 1
	fs.mu.Unlock()
	if err := fs.SetRetained("large/retained/trigger", &protocol.PublishPacket{
		Topic:   "large/retained/trigger",
		Payload: []byte("ok"),
		Retain:  true,
	}); err != nil {
		t.Fatal(err)
	}
	fs.compactWg.Wait()

	info, err := os.Stat(fs.snapPath())
	if err != nil {
		t.Fatalf("expected state.snap to exist: %v", err)
	}
	if info.Size() <= MaxStoreFrameBytes {
		t.Fatalf("expected state.snap > %d bytes, got %d", MaxStoreFrameBytes, info.Size())
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopening must succeed despite state.snap > MaxStoreFrameBytes.
	fs2, err := NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore failed to load >16MiB snapshot: %v", err)
	}
	defer fs2.Close()

	all, err := fs2.GetAllRetained()
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 18 {
		t.Fatalf("expected 18 retained messages after reopen, got %d", len(all))
	}
}
