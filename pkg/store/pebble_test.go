package store

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

func TestPebbleStoreRetainedAndOffline(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "pebble_test_*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	dbPath := filepath.Join(tempDir, "pebble_data")
	store, err := NewPebbleStore(dbPath)
	if err != nil {
		t.Fatalf("NewPebbleStore failed: %v", err)
	}
	defer store.Close()

	// 1. Test Retained messages
	msg1 := &protocol.PublishPacket{
		Topic:   "sensor/temp",
		Payload: []byte("25.4C"),
		QoS:     1,
		Retain:  true,
		Properties: &protocol.Properties{
			ContentType: "text/plain",
		},
	}
	msg1.Properties.AddUserProperty("device", "d-001")

	if err := store.SetRetained("sensor/temp", msg1); err != nil {
		t.Fatalf("SetRetained failed: %v", err)
	}

	got, err := store.GetRetained("sensor/temp")
	if err != nil || got == nil {
		t.Fatalf("GetRetained failed: %v, got: %v", err, got)
	}
	if got.Topic != msg1.Topic || !bytes.Equal(got.Payload, msg1.Payload) {
		t.Fatalf("Retained message mismatch: got %v", got)
	}
	if got.Properties == nil || got.Properties.ContentType != "text/plain" {
		t.Fatalf("Expected properties preserved in PebbleStore")
	}

	// GetAllRetained
	all, err := store.GetAllRetained()
	if err != nil || len(all) != 1 {
		t.Fatalf("GetAllRetained failed: %v, count: %d", err, len(all))
	}

	// DeleteRetained
	if err := store.DeleteRetained("sensor/temp"); err != nil {
		t.Fatalf("DeleteRetained failed: %v", err)
	}
	gotAfterDel, err := store.GetRetained("sensor/temp")
	if err != nil || gotAfterDel != nil {
		t.Fatalf("Expected nil after delete, got: %v", gotAfterDel)
	}

	// 2. Test Offline messages
	clientID := "client-test-pebble"
	off1 := &protocol.PublishPacket{
		Topic:   "orders/pending",
		Payload: []byte("order-1001"),
		QoS:     1,
	}
	off2 := &protocol.PublishPacket{
		Topic:   "orders/pending",
		Payload: []byte("order-1002"),
		QoS:     2,
	}

	if err := store.StoreOffline(clientID, off1); err != nil {
		t.Fatalf("StoreOffline 1 failed: %v", err)
	}
	if err := store.StoreOffline(clientID, off2); err != nil {
		t.Fatalf("StoreOffline 2 failed: %v", err)
	}

	// FetchOffline should retrieve both messages and clear them
	fetched, err := store.FetchOffline(clientID)
	if err != nil || len(fetched) != 2 {
		t.Fatalf("FetchOffline failed: %v, count: %d", err, len(fetched))
	}
	if !bytes.Equal(fetched[0].Payload, off1.Payload) || !bytes.Equal(fetched[1].Payload, off2.Payload) {
		t.Fatalf("Fetched messages mismatch: %s, %s", string(fetched[0].Payload), string(fetched[1].Payload))
	}

	// Second fetch should be empty
	fetchedAgain, err := store.FetchOffline(clientID)
	if err != nil || len(fetchedAgain) != 0 {
		t.Fatalf("Expected empty fetchedAgain, got %d", len(fetchedAgain))
	}
}

func TestPebbleStore_PrefixCollisionExpirySessionsAndDoubleClose(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "pebble_adv_test_*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	dbPath := filepath.Join(tempDir, "pebble_data")
	s, err := NewPebbleStore(dbPath)
	if err != nil {
		t.Fatalf("NewPebbleStore failed: %v", err)
	}

	// 1. ClientID prefix collision: dev:1 vs dev:1:sensor
	if err := s.StoreOffline("dev:1", &protocol.PublishPacket{Topic: "t1", Payload: []byte("m1"), QoS: 1}); err != nil {
		t.Fatalf("StoreOffline dev:1 failed: %v", err)
	}
	if err := s.StoreOffline("dev:1:sensor", &protocol.PublishPacket{Topic: "t2", Payload: []byte("m2"), QoS: 1}); err != nil {
		t.Fatalf("StoreOffline dev:1:sensor failed: %v", err)
	}

	gotDev1, err := s.FetchOffline("dev:1")
	if err != nil || len(gotDev1) != 1 || string(gotDev1[0].Payload) != "m1" {
		t.Fatalf("dev:1 offline mismatch: err=%v, got=%+v", err, gotDev1)
	}
	gotSensor, err := s.FetchOffline("dev:1:sensor")
	if err != nil || len(gotSensor) != 1 || string(gotSensor[0].Payload) != "m2" {
		t.Fatalf("dev:1:sensor offline mismatch (collision!): err=%v, got=%+v", err, gotSensor)
	}

	// 2. V5 Properties & MessageExpiryInterval
	expShort := uint32(1)
	expLong := uint32(10)
	if err := s.SetRetained("exp/short", &protocol.PublishPacket{
		Topic: "exp/short", Payload: []byte("gone"), QoS: 1, Retain: true,
		Properties: &protocol.Properties{MessageExpiryInterval: &expShort},
	}); err != nil {
		t.Fatalf("SetRetained short failed: %v", err)
	}
	if err := s.SetRetained("exp/long", &protocol.PublishPacket{
		Topic: "exp/long", Payload: []byte("keep"), QoS: 1, Retain: true,
		Properties: &protocol.Properties{
			MessageExpiryInterval: &expLong,
			ContentType:           "application/json",
		},
	}); err != nil {
		t.Fatalf("SetRetained long failed: %v", err)
	}
	if err := s.StoreOffline("exp-client", &protocol.PublishPacket{
		Topic: "exp/off", Payload: []byte("off-gone"), QoS: 1,
		Properties: &protocol.Properties{MessageExpiryInterval: &expShort},
	}); err != nil {
		t.Fatalf("StoreOffline expired failed: %v", err)
	}

	time.Sleep(2100 * time.Millisecond)

	if got, err := s.GetRetained("exp/short"); err != nil || got != nil {
		t.Fatalf("expected exp/short to be expired and nil, got=%+v, err=%v", got, err)
	}
	gotLong, err := s.GetRetained("exp/long")
	if err != nil || gotLong == nil || gotLong.Properties == nil || gotLong.Properties.MessageExpiryInterval == nil {
		t.Fatalf("expected exp/long to remain with properties, got=%+v, err=%v", gotLong, err)
	}
	if *gotLong.Properties.MessageExpiryInterval >= 10 {
		t.Fatalf("expected decremented MessageExpiryInterval < 10, got %d", *gotLong.Properties.MessageExpiryInterval)
	}
	allRet, err := s.GetAllRetained()
	if err != nil || len(allRet) != 1 || allRet[0].Topic != "exp/long" {
		t.Fatalf("expected only exp/long in GetAllRetained, got=%+v, err=%v", allRet, err)
	}
	offExp, err := s.FetchOffline("exp-client")
	if err != nil || len(offExp) != 0 {
		t.Fatalf("expected expired offline message filtered out, got=%+v, err=%v", offExp, err)
	}

	// 3. Session persistence across reopen + offline seq ordering across reopen
	sess := &PersistedSession{
		ClientID:       "p-sess-1",
		CleanSession:   false,
		ExpiryInterval: 120,
		DisconnectedAt: time.Now().Unix(),
		Subscriptions: map[string]PersistedSub{
			"sensors/#": {QoS: 2, NoLocal: true, RetainAsPublished: true, RetainHandling: 1, SubscriptionID: 42},
		},
	}
	if err := s.SaveSession(sess); err != nil {
		t.Fatalf("SaveSession failed: %v", err)
	}
	if err := s.StoreOffline("order-c", &protocol.PublishPacket{Topic: "o", Payload: []byte("first"), QoS: 1}); err != nil {
		t.Fatalf("StoreOffline first failed: %v", err)
	}

	// Double Close safety
	if err := s.Close(); err != nil {
		t.Fatalf("First Close failed: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Second Close failed: %v", err)
	}

	// Reopen and verify session & chronological ordering
	s2, err := NewPebbleStore(dbPath)
	if err != nil {
		t.Fatalf("Reopen NewPebbleStore failed: %v", err)
	}
	defer s2.Close()

	sessions, err := s2.LoadAllSessions()
	if err != nil || len(sessions) != 1 || sessions[0].ClientID != "p-sess-1" {
		t.Fatalf("LoadAllSessions mismatch: err=%v, sessions=%+v", err, sessions)
	}
	if sub := sessions[0].Subscriptions["sensors/#"]; sub.QoS != 2 || !sub.NoLocal || sub.SubscriptionID != 42 {
		t.Fatalf("Loaded subscription mismatch: %+v", sub)
	}
	if err := s2.DeleteSession("p-sess-1"); err != nil {
		t.Fatalf("DeleteSession failed: %v", err)
	}
	sessionsAfter, _ := s2.LoadAllSessions()
	if len(sessionsAfter) != 0 {
		t.Fatalf("expected 0 sessions after delete, got %d", len(sessionsAfter))
	}

	if err := s2.StoreOffline("order-c", &protocol.PublishPacket{Topic: "o", Payload: []byte("second"), QoS: 1}); err != nil {
		t.Fatalf("StoreOffline second failed: %v", err)
	}
	ordered, err := s2.FetchOffline("order-c")
	if err != nil || len(ordered) != 2 || string(ordered[0].Payload) != "first" || string(ordered[1].Payload) != "second" {
		t.Fatalf("expected [first, second] across reopen, got %+v (err=%v)", ordered, err)
	}
}

func TestPebbleStore_BatchBoundedSyncAndInflightSession(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "pebble_batch_test_*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	s, err := NewPebbleStore(filepath.Join(tempDir, "pebble_data"))
	if err != nil {
		t.Fatalf("NewPebbleStore failed: %v", err)
	}
	defer s.Close()

	var _ OfflineBatchStore = s
	s.SetSyncWrites(true)
	s.SetMaxOfflinePerClient(4)

	for i := 0; i < 6; i++ {
		if err := s.StoreOffline("p-batch", &protocol.PublishPacket{
			Topic:   "t/batch",
			Payload: []byte{byte('A' + i)},
			QoS:     1,
			Properties: &protocol.Properties{
				SubscriptionIdentifiers: []int{100 + i},
			},
		}); err != nil {
			t.Fatalf("StoreOffline %d failed: %v", i, err)
		}
	}

	b1, more1, err := s.FetchOfflineBatch("p-batch", 2)
	if err != nil || !more1 || len(b1) != 2 {
		t.Fatalf("batch 1 mismatch: err=%v more=%v len=%d", err, more1, len(b1))
	}
	if b1[0].Payload[0] != 'C' || b1[1].Payload[0] != 'D' {
		t.Fatalf("unexpected bounded batch1 payloads: %s %s", b1[0].Payload, b1[1].Payload)
	}
	if b1[0].Properties == nil || len(b1[0].Properties.SubscriptionIdentifiers) != 1 || b1[0].Properties.SubscriptionIdentifiers[0] != 102 {
		t.Fatalf("SubscriptionIdentifiers lost in PebbleStore: %+v", b1[0].Properties)
	}

	b2, more2, err := s.FetchOfflineBatch("p-batch", 5)
	if err != nil || more2 || len(b2) != 2 {
		t.Fatalf("batch 2 mismatch: err=%v more=%v len=%d", err, more2, len(b2))
	}
	if b2[0].Payload[0] != 'E' || b2[1].Payload[0] != 'F' {
		t.Fatalf("unexpected batch2 payloads: %s %s", b2[0].Payload, b2[1].Payload)
	}

	// Session inflight roundtrip
	sess := &PersistedSession{
		ClientID: "p-inf",
		Inflight: []PersistedInflight{
			{PacketID: 3, State: 0, Message: StoredMessage{Topic: "t", Payload: []byte("m"), QoS: 1, PacketID: 3}},
		},
		QoS2Inflight: []uint16{8, 9},
	}
	if err := s.SaveSession(sess); err != nil {
		t.Fatalf("SaveSession failed: %v", err)
	}
	sessions, err := s.LoadAllSessions()
	if err != nil || len(sessions) != 1 || len(sessions[0].Inflight) != 1 || len(sessions[0].QoS2Inflight) != 2 {
		t.Fatalf("LoadAllSessions inflight mismatch: err=%v sessions=%+v", err, sessions)
	}
}
