package store

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

var errMockDiskFull = errors.New("mock disk full: write failed")

// FaultyStore injects artificial failures for testing resilience
type FaultyStore struct {
	FailSetRetained   bool
	FailGetRetained   bool
	FailDeleteRetain  bool
	FailStoreOffline  bool
	FailFetchOffline  bool
	FailClearOffline  bool
	FailSaveSession   bool
	FailDeleteSession bool
	FailLoadSessions  bool
	Underlying        MessageStore
}

func (f *FaultyStore) SetRetained(topic string, msg *protocol.PublishPacket) error {
	if f.FailSetRetained {
		return errMockDiskFull
	}
	if f.Underlying != nil {
		return f.Underlying.SetRetained(topic, msg)
	}
	return nil
}

func (f *FaultyStore) GetRetained(topic string) (*protocol.PublishPacket, error) {
	if f.FailGetRetained {
		return nil, errMockDiskFull
	}
	if f.Underlying != nil {
		return f.Underlying.GetRetained(topic)
	}
	return nil, nil
}

func (f *FaultyStore) DeleteRetained(topic string) error {
	if f.FailDeleteRetain {
		return errMockDiskFull
	}
	if f.Underlying != nil {
		return f.Underlying.DeleteRetained(topic)
	}
	return nil
}

func (f *FaultyStore) GetAllRetained() ([]*protocol.PublishPacket, error) {
	if f.FailGetRetained {
		return nil, errMockDiskFull
	}
	if f.Underlying != nil {
		return f.Underlying.GetAllRetained()
	}
	return nil, nil
}

func (f *FaultyStore) StoreOffline(clientID string, msg *protocol.PublishPacket) error {
	if f.FailStoreOffline {
		return errMockDiskFull
	}
	if f.Underlying != nil {
		return f.Underlying.StoreOffline(clientID, msg)
	}
	return nil
}

func (f *FaultyStore) FetchOffline(clientID string) ([]*protocol.PublishPacket, error) {
	if f.FailFetchOffline {
		return nil, errMockDiskFull
	}
	if f.Underlying != nil {
		return f.Underlying.FetchOffline(clientID)
	}
	return nil, nil
}

func (f *FaultyStore) ClearOffline(clientID string) error {
	if f.FailClearOffline {
		return errMockDiskFull
	}
	if f.Underlying != nil {
		return f.Underlying.ClearOffline(clientID)
	}
	return nil
}

func (f *FaultyStore) SaveSession(sess *PersistedSession) error {
	if f.FailSaveSession {
		return errMockDiskFull
	}
	if f.Underlying != nil {
		return f.Underlying.SaveSession(sess)
	}
	return nil
}

func (f *FaultyStore) DeleteSession(clientID string) error {
	if f.FailDeleteSession {
		return errMockDiskFull
	}
	if f.Underlying != nil {
		return f.Underlying.DeleteSession(clientID)
	}
	return nil
}

func (f *FaultyStore) LoadAllSessions() ([]*PersistedSession, error) {
	if f.FailLoadSessions {
		return nil, errMockDiskFull
	}
	if f.Underlying != nil {
		return f.Underlying.LoadAllSessions()
	}
	return nil, nil
}

func (f *FaultyStore) Close() error {
	if f.Underlying != nil {
		return f.Underlying.Close()
	}
	return nil
}

func TestFaultyStore_ErrorInjection(t *testing.T) {
	mem := NewMemoryStore()
	faulty := &FaultyStore{
		Underlying: mem,
	}

	pkt := &protocol.PublishPacket{
		Topic:   "test/fault",
		Payload: []byte("val"),
		QoS:     1,
		Retain:  true,
	}

	// 1. Success path
	if err := faulty.SetRetained(pkt.Topic, pkt); err != nil {
		t.Fatalf("Expected success, got: %v", err)
	}

	// 2. Inject SetRetained failure
	faulty.FailSetRetained = true
	if err := faulty.SetRetained(pkt.Topic, pkt); err != errMockDiskFull {
		t.Fatalf("Expected errMockDiskFull, got: %v", err)
	}

	// 3. Inject GetRetained failure
	faulty.FailGetRetained = true
	if _, err := faulty.GetRetained(pkt.Topic); err != errMockDiskFull {
		t.Fatalf("Expected errMockDiskFull on GetRetained, got: %v", err)
	}
	if _, err := faulty.GetAllRetained(); err != errMockDiskFull {
		t.Fatalf("Expected errMockDiskFull on GetAllRetained, got: %v", err)
	}

	// 4. Inject Offline failure
	faulty.FailStoreOffline = true
	if err := faulty.StoreOffline("c1", pkt); err != errMockDiskFull {
		t.Fatalf("Expected errMockDiskFull on StoreOffline, got: %v", err)
	}

	faulty.FailFetchOffline = true
	if _, err := faulty.FetchOffline("c1"); err != errMockDiskFull {
		t.Fatalf("Expected errMockDiskFull on FetchOffline, got: %v", err)
	}

	// 5. Inject Session failure
	faulty.FailSaveSession = true
	if err := faulty.SaveSession(&PersistedSession{ClientID: "c1"}); err != errMockDiskFull {
		t.Fatalf("Expected errMockDiskFull on SaveSession, got: %v", err)
	}
	faulty.FailLoadSessions = true
	if _, err := faulty.LoadAllSessions(); err != errMockDiskFull {
		t.Fatalf("Expected errMockDiskFull on LoadAllSessions, got: %v", err)
	}
	faulty.FailDeleteSession = true
	if err := faulty.DeleteSession("c1"); err != errMockDiskFull {
		t.Fatalf("Expected errMockDiskFull on DeleteSession, got: %v", err)
	}
}

func TestFilterAndDecrementExpiryAndClone(t *testing.T) {
	expiry := uint32(30)
	sm := &StoredMessage{
		Topic:   "v5/expiry",
		Payload: []byte("hello"),
		QoS:     1,
		Retain:  true,
		SavedAt: 1000,
		Properties: &protocol.Properties{
			ContentType:           "application/json",
			CorrelationData:       []byte{1, 2, 3},
			MessageExpiryInterval: &expiry,
			UserProperties:        []protocol.UserPropertyEntry{{Key: "k", Value: "v"}},
		},
	}

	// Elapsed 12s -> remaining 18s
	pkt, valid := FilterAndDecrementExpiry(sm, 1012)
	if !valid || pkt == nil {
		t.Fatalf("expected valid packet at t=1012")
	}
	if pkt.Properties == nil || pkt.Properties.MessageExpiryInterval == nil || *pkt.Properties.MessageExpiryInterval != 18 {
		t.Fatalf("expected remaining expiry 18, got %+v", pkt.Properties)
	}

	// Mutating returned packet must not mutate StoredMessage
	pkt.Payload[0] = 'X'
	pkt.Properties.CorrelationData[0] = 99
	pkt.Properties.UserProperties[0].Value = "changed"
	if !bytes.Equal(sm.Payload, []byte("hello")) || sm.Properties.CorrelationData[0] != 1 || sm.Properties.UserProperties[0].Value != "v" {
		t.Fatalf("mutating cloned packet affected stored message")
	}

	// Expired at t=1030
	if expPkt, ok := FilterAndDecrementExpiry(sm, 1030); ok || expPkt != nil {
		t.Fatalf("expected expired packet at t=1030, got %+v", expPkt)
	}
}

func TestMemoryStore_DeepCloneExpiryAndSessions(t *testing.T) {
	mem := NewMemoryStore()
	defer mem.Close()

	exp := uint32(1)
	pkt := &protocol.PublishPacket{
		Topic:   "mem/test",
		Payload: []byte("abc"),
		QoS:     1,
		Retain:  true,
		Properties: &protocol.Properties{
			MessageExpiryInterval: &exp,
			CorrelationData:       []byte("corr"),
		},
	}
	if err := mem.SetRetained("mem/test", pkt); err != nil {
		t.Fatalf("SetRetained failed: %v", err)
	}
	pkt.Payload[0] = 'Z'
	pkt.Properties.CorrelationData[0] = 'X'

	got, err := mem.GetRetained("mem/test")
	if err != nil || got == nil {
		t.Fatalf("GetRetained failed: %v, got=%v", err, got)
	}
	if string(got.Payload) != "abc" || string(got.Properties.CorrelationData) != "corr" {
		t.Fatalf("MemoryStore did not deep-clone retained message")
	}

	time.Sleep(2100 * time.Millisecond)
	expired, err := mem.GetRetained("mem/test")
	if err != nil || expired != nil {
		t.Fatalf("expected expired retained message to be nil, got=%v, err=%v", expired, err)
	}

	sess := &PersistedSession{
		ClientID:       "mem-client",
		CleanSession:   false,
		ExpiryInterval: 3600,
		DisconnectedAt: time.Now().Unix(),
		Subscriptions: map[string]PersistedSub{
			"a/b": {QoS: 1, NoLocal: true, RetainAsPublished: true, RetainHandling: 1, SubscriptionID: 7},
		},
	}
	if err := mem.SaveSession(sess); err != nil {
		t.Fatalf("SaveSession failed: %v", err)
	}
	sess.Subscriptions["other"] = PersistedSub{QoS: 0}

	loaded, err := mem.LoadAllSessions()
	if err != nil || len(loaded) != 1 {
		t.Fatalf("LoadAllSessions failed: %v, len=%d", err, len(loaded))
	}
	if len(loaded[0].Subscriptions) != 1 || loaded[0].Subscriptions["a/b"].SubscriptionID != 7 {
		t.Fatalf("unexpected loaded session: %+v", loaded[0])
	}

	if err := mem.DeleteSession("mem-client"); err != nil {
		t.Fatalf("DeleteSession failed: %v", err)
	}
	loadedAfter, _ := mem.LoadAllSessions()
	if len(loadedAfter) != 0 {
		t.Fatalf("expected 0 sessions after delete, got %d", len(loadedAfter))
	}
}

func TestStore_SubIDsBatchBoundedAndInflightSession(t *testing.T) {
	mem := NewMemoryStore()
	defer mem.Close()

	// 1. cloneProperties deep-copies SubscriptionIdentifiers
	pkt := &protocol.PublishPacket{
		Topic:   "subid/test",
		Payload: []byte("hello"),
		QoS:     1,
		Retain:  true,
		Properties: &protocol.Properties{
			SubscriptionIdentifiers: []int{11, 22, 33},
		},
	}
	if err := mem.SetRetained("subid/test", pkt); err != nil {
		t.Fatalf("SetRetained failed: %v", err)
	}
	pkt.Properties.SubscriptionIdentifiers[0] = 999

	got, err := mem.GetRetained("subid/test")
	if err != nil || got == nil || got.Properties == nil {
		t.Fatalf("GetRetained failed: %v, got=%v", err, got)
	}
	if len(got.Properties.SubscriptionIdentifiers) != 3 || got.Properties.SubscriptionIdentifiers[0] != 11 {
		t.Fatalf("SubscriptionIdentifiers mutated or lost: %v", got.Properties.SubscriptionIdentifiers)
	}

	// 2. Bounded offline queue (FIFO eviction) + FetchOfflineBatch
	mem.SetMaxOfflinePerClient(5)
	for i := 0; i < 8; i++ {
		if err := mem.StoreOffline("bounded-c", &protocol.PublishPacket{
			Topic:   "t",
			Payload: []byte{byte('0' + i)},
			QoS:     1,
		}); err != nil {
			t.Fatalf("StoreOffline %d failed: %v", i, err)
		}
	}
	// Should retain latest 5: '3','4','5','6','7'
	b1, hasMore, err := mem.FetchOfflineBatch("bounded-c", 3)
	if err != nil || !hasMore || len(b1) != 3 {
		t.Fatalf("FetchOfflineBatch 1 mismatch: err=%v hasMore=%v len=%d", err, hasMore, len(b1))
	}
	if b1[0].Payload[0] != '3' || b1[2].Payload[0] != '5' {
		t.Fatalf("unexpected batch1 payloads: %s %s", b1[0].Payload, b1[2].Payload)
	}
	b2, hasMore, err := mem.FetchOfflineBatch("bounded-c", 3)
	if err != nil || hasMore || len(b2) != 2 {
		t.Fatalf("FetchOfflineBatch 2 mismatch: err=%v hasMore=%v len=%d", err, hasMore, len(b2))
	}
	if b2[0].Payload[0] != '6' || b2[1].Payload[0] != '7' {
		t.Fatalf("unexpected batch2 payloads: %s %s", b2[0].Payload, b2[1].Payload)
	}

	// 3. PersistedSession Inflight and QoS2Inflight roundtrip + deep copy
	sess := &PersistedSession{
		ClientID:     "inf-c",
		CleanSession: false,
		Inflight: []PersistedInflight{
			{
				PacketID: 7,
				State:    1,
				Message: StoredMessage{
					Topic:    "a/b",
					Payload:  []byte("qos2"),
					QoS:      2,
					PacketID: 7,
					Properties: &protocol.Properties{
						SubscriptionIdentifiers: []int{5},
					},
				},
			},
		},
		QoS2Inflight: []uint16{10, 20},
	}
	if err := mem.SaveSession(sess); err != nil {
		t.Fatalf("SaveSession failed: %v", err)
	}
	sess.Inflight[0].Message.Payload[0] = 'X'
	sess.QoS2Inflight[0] = 999

	loaded, err := mem.LoadAllSessions()
	if err != nil || len(loaded) != 1 {
		t.Fatalf("LoadAllSessions failed: %v, len=%d", err, len(loaded))
	}
	if len(loaded[0].Inflight) != 1 || string(loaded[0].Inflight[0].Message.Payload) != "qos2" || loaded[0].Inflight[0].State != 1 {
		t.Fatalf("Inflight roundtrip mismatch: %+v", loaded[0].Inflight)
	}
	if len(loaded[0].QoS2Inflight) != 2 || loaded[0].QoS2Inflight[0] != 10 {
		t.Fatalf("QoS2Inflight roundtrip mismatch: %v", loaded[0].QoS2Inflight)
	}
}
