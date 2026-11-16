package store

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"mqtt/pkg/protocol"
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
