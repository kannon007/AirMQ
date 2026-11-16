package store

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mqtt/pkg/protocol"
)

func TestBadgerStoreRetainedAndOffline(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "badger-mqtt-test-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	dbPath := filepath.Join(tempDir, "data")
	store, err := NewBadgerStore(dbPath)
	if err != nil {
		t.Fatalf("Failed to create BadgerStore: %v", err)
	}

	// 1. Test Retained
	pkt := &protocol.PublishPacket{
		Topic:    "home/temp",
		Payload:  []byte("21.5"),
		QoS:      1,
		Retain:   true,
		PacketID: 10,
	}

	if err := store.SetRetained(pkt.Topic, pkt); err != nil {
		t.Fatalf("SetRetained failed: %v", err)
	}

	retrieved, err := store.GetRetained("home/temp")
	if err != nil || retrieved == nil {
		t.Fatalf("GetRetained failed: %v, retrieved: %+v", err, retrieved)
	}
	if !bytes.Equal(retrieved.Payload, pkt.Payload) {
		t.Fatalf("Payload mismatch: got %s, want %s", retrieved.Payload, pkt.Payload)
	}

	all, err := store.GetAllRetained()
	if err != nil || len(all) != 1 {
		t.Fatalf("GetAllRetained expected 1, got %d", len(all))
	}

	// 2. Test Offline Messages
	off1 := &protocol.PublishPacket{Topic: "alerts/1", Payload: []byte("warning"), QoS: 1}
	off2 := &protocol.PublishPacket{Topic: "alerts/2", Payload: []byte("critical"), QoS: 1}

	if err := store.StoreOffline("clientA", off1); err != nil {
		t.Fatalf("StoreOffline off1 failed: %v", err)
	}
	if err := store.StoreOffline("clientA", off2); err != nil {
		t.Fatalf("StoreOffline off2 failed: %v", err)
	}

	fetched, err := store.FetchOffline("clientA")
	if err != nil || len(fetched) != 2 {
		t.Fatalf("FetchOffline expected 2, got %d", len(fetched))
	}

	// Second fetch should be empty
	fetched2, err := store.FetchOffline("clientA")
	if err != nil || len(fetched2) != 0 {
		t.Fatalf("Second FetchOffline expected 0, got %d", len(fetched2))
	}

	_ = store.Close()
}

func TestBadgerStore_PropertiesPrefixCollisionExpirySessionsAndDoubleClose(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "badger-adv-test-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	dbPath := filepath.Join(tempDir, "data")
	s, err := NewBadgerStore(dbPath)
	if err != nil {
		t.Fatalf("Failed to create BadgerStore: %v", err)
	}

	// 1. ClientID prefix collision: dev:1 vs dev:1:sensor + V5 Properties on offline
	off1 := &protocol.PublishPacket{
		Topic:   "t1",
		Payload: []byte("m1"),
		QoS:     1,
		Properties: &protocol.Properties{
			ContentType:     "text/plain",
			CorrelationData: []byte("corr-1"),
		},
	}
	off1.Properties.AddUserProperty("env", "prod")
	if err := s.StoreOffline("dev:1", off1); err != nil {
		t.Fatalf("StoreOffline dev:1 failed: %v", err)
	}
	if err := s.StoreOffline("dev:1:sensor", &protocol.PublishPacket{Topic: "t2", Payload: []byte("m2"), QoS: 1}); err != nil {
		t.Fatalf("StoreOffline dev:1:sensor failed: %v", err)
	}

	gotDev1, err := s.FetchOffline("dev:1")
	if err != nil || len(gotDev1) != 1 || string(gotDev1[0].Payload) != "m1" {
		t.Fatalf("dev:1 offline mismatch: err=%v, got=%+v", err, gotDev1)
	}
	if gotDev1[0].Properties == nil || gotDev1[0].Properties.ContentType != "text/plain" || !bytes.Equal(gotDev1[0].Properties.CorrelationData, []byte("corr-1")) {
		t.Fatalf("V5 Properties not preserved in BadgerStore FetchOffline: %+v", gotDev1[0].Properties)
	}
	if val, ok := gotDev1[0].Properties.GetUserProperty("env"); !ok || val != "prod" {
		t.Fatalf("UserProperty lost in BadgerStore FetchOffline: %+v", gotDev1[0].Properties)
	}

	gotSensor, err := s.FetchOffline("dev:1:sensor")
	if err != nil || len(gotSensor) != 1 || string(gotSensor[0].Payload) != "m2" {
		t.Fatalf("dev:1:sensor offline mismatch (collision!): err=%v, got=%+v", err, gotSensor)
	}

	// 2. V5 Properties on retained + MessageExpiryInterval expiration & decrement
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
			ContentType:           "application/octet-stream",
			ResponseTopic:         "reply/here",
		},
	}); err != nil {
		t.Fatalf("SetRetained long failed: %v", err)
	}

	time.Sleep(2100 * time.Millisecond)

	if got, err := s.GetRetained("exp/short"); err != nil || got != nil {
		t.Fatalf("expected exp/short expired and nil, got=%+v, err=%v", got, err)
	}
	gotLong, err := s.GetRetained("exp/long")
	if err != nil || gotLong == nil || gotLong.Properties == nil {
		t.Fatalf("expected exp/long with properties, got=%+v, err=%v", gotLong, err)
	}
	if gotLong.Properties.ContentType != "application/octet-stream" || gotLong.Properties.ResponseTopic != "reply/here" {
		t.Fatalf("expected retained properties preserved, got=%+v", gotLong.Properties)
	}
	if gotLong.Properties.MessageExpiryInterval == nil || *gotLong.Properties.MessageExpiryInterval >= 10 {
		t.Fatalf("expected decremented MessageExpiryInterval < 10, got=%v", gotLong.Properties.MessageExpiryInterval)
	}
	allRet, err := s.GetAllRetained()
	if err != nil || len(allRet) != 1 || allRet[0].Topic != "exp/long" || allRet[0].Properties == nil {
		t.Fatalf("GetAllRetained mismatch: err=%v, all=%+v", err, allRet)
	}

	// 3. Session persistence across reopen + double Close safety
	sess := &PersistedSession{
		ClientID:       "b-sess-1",
		CleanSession:   false,
		ExpiryInterval: 600,
		DisconnectedAt: time.Now().Unix(),
		Subscriptions: map[string]PersistedSub{
			"factory/+": {QoS: 1, NoLocal: true, RetainAsPublished: false, RetainHandling: 2, SubscriptionID: 99},
		},
	}
	if err := s.SaveSession(sess); err != nil {
		t.Fatalf("SaveSession failed: %v", err)
	}
	if err := s.StoreOffline("order-b", &protocol.PublishPacket{Topic: "o", Payload: []byte("first"), QoS: 1}); err != nil {
		t.Fatalf("StoreOffline first failed: %v", err)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("First Close failed: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Second Close failed: %v", err)
	}

	s2, err := NewBadgerStore(dbPath)
	if err != nil {
		t.Fatalf("Reopen BadgerStore failed: %v", err)
	}
	defer s2.Close()

	sessions, err := s2.LoadAllSessions()
	if err != nil || len(sessions) != 1 || sessions[0].ClientID != "b-sess-1" {
		t.Fatalf("LoadAllSessions mismatch: err=%v, sessions=%+v", err, sessions)
	}
	if sub := sessions[0].Subscriptions["factory/+"]; sub.QoS != 1 || !sub.NoLocal || sub.RetainHandling != 2 || sub.SubscriptionID != 99 {
		t.Fatalf("Loaded subscription mismatch: %+v", sub)
	}
	if err := s2.DeleteSession("b-sess-1"); err != nil {
		t.Fatalf("DeleteSession failed: %v", err)
	}
	sessionsAfter, _ := s2.LoadAllSessions()
	if len(sessionsAfter) != 0 {
		t.Fatalf("expected 0 sessions after delete, got %d", len(sessionsAfter))
	}

	if err := s2.StoreOffline("order-b", &protocol.PublishPacket{Topic: "o", Payload: []byte("second"), QoS: 1}); err != nil {
		t.Fatalf("StoreOffline second failed: %v", err)
	}
	ordered, err := s2.FetchOffline("order-b")
	if err != nil || len(ordered) != 2 || string(ordered[0].Payload) != "first" || string(ordered[1].Payload) != "second" {
		t.Fatalf("expected [first, second] across reopen, got %+v (err=%v)", ordered, err)
	}
}
