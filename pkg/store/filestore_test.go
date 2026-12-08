package store

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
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
	s, err := NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	// Shrink segment & compaction thresholds to force multiple rotations & WAL compaction
	s.segmentBytes = 2048
	s.compactBytes = 1024
	s.SetMaxOfflinePerClient(50)
	s.SetSyncWrites(true)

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
