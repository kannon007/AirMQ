package session

import (
	"sync"
	"testing"
	"time"

	"mqtt/pkg/protocol"
	"mqtt/pkg/trie"
)

func TestPacketIDAllocator(t *testing.T) {
	alloc := NewPacketIDAllocator()

	id1, err := alloc.Allocate()
	if err != nil || id1 != 1 {
		t.Fatalf("Expected ID 1, got %d, err: %v", id1, err)
	}

	id2, err := alloc.Allocate()
	if err != nil || id2 != 2 {
		t.Fatalf("Expected ID 2, got %d, err: %v", id2, err)
	}

	if !alloc.IsInUse(1) {
		t.Errorf("Expected ID 1 in use")
	}

	alloc.Release(1)
	if alloc.IsInUse(1) {
		t.Errorf("Expected ID 1 freed")
	}

	// Should reallocate 1 or continue sequentially
	id3, err := alloc.Allocate()
	if err != nil {
		t.Fatalf("Allocate error: %v", err)
	}
	if id3 != 1 && id3 != 3 {
		t.Errorf("Expected ID 1 or 3, got %d", id3)
	}
}

func TestInflightQueue(t *testing.T) {
	q := NewInflightQueue(16)

	msg := &InflightMessage{
		PacketID: 100,
		Packet: &protocol.PublishPacket{
			Topic: "test/topic",
		},
	}

	if err := q.Push(msg); err != nil {
		t.Fatalf("Push error: %v", err)
	}

	if q.Len() != 1 {
		t.Fatalf("Expected Len 1, got %d", q.Len())
	}

	acked, ok := q.Ack(100)
	if !ok || acked == nil || acked.PacketID != 100 {
		t.Fatalf("Ack failed, ok: %v, acked: %+v", ok, acked)
	}

	if q.Len() != 0 {
		t.Fatalf("Expected Len 0 after ack, got %d", q.Len())
	}
}

func TestConcurrentSessionManager(t *testing.T) {
	sm := NewSessionManager()
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cid := "client"
			s, _ := sm.GetOrSet(cid, false)
			s.AddSubscription("sensor/test", 1)
			_ = s.GetSubscriptions()
		}(i)
	}

	wg.Wait()
	sess, found := sm.Get("client")
	if !found {
		t.Fatalf("Expected to find session for 'client'")
	}
	subs := sess.GetSubscriptions()
	if subs["sensor/test"] != 1 {
		t.Fatalf("Subscription missing or incorrect QoS: %+v", subs)
	}
}

func TestSessionExpiry(t *testing.T) {
	sm := NewSessionManager()
	s, _ := sm.GetOrSet("expiring_client", false)
	s.AddSubscription("test/topic", 1)

	// Currently connected
	if s.IsExpired(time.Now()) {
		t.Fatalf("Connected session should not be expired")
	}

	// Disconnected with 2s expiry
	now := time.Now()
	s.SetDisconnected(now, 2)

	// Not yet expired after 1s
	if s.IsExpired(now.Add(1 * time.Second)) {
		t.Fatalf("Session should not be expired after 1s")
	}

	// Expired after 2s
	if !s.IsExpired(now.Add(2 * time.Second)) {
		t.Fatalf("Session should be expired after 2s")
	}

	// Reconnect resets expiry
	s.SetConnected()
	if s.IsExpired(now.Add(5 * time.Second)) {
		t.Fatalf("Reconnected session should not be expired")
	}

	// Never expires with 0xFFFFFFFF
	s.SetDisconnected(now, 0xFFFFFFFF)
	if s.IsExpired(now.Add(1000 * time.Hour)) {
		t.Fatalf("Session with 0xFFFFFFFF expiry should never expire")
	}
}

func TestCleanExpiredSessions(t *testing.T) {
	sm := NewSessionManager()
	s1, _ := sm.GetOrSet("client1", false)
	s2, _ := sm.GetOrSet("client2", false)
	s3, _ := sm.GetOrSet("client3", false)

	now := time.Now()
	s1.SetDisconnected(now.Add(-10*time.Second), 5) // Expired 5s ago
	s2.SetDisconnected(now, 60)                     // Still valid for 60s
	// s3 remains connected
	_ = s3

	expired := sm.CleanExpiredSessions(now)
	if len(expired) != 1 || expired[0].ClientID != "client1" {
		t.Fatalf("Expected only client1 to be expired, got %v", expired)
	}

	if _, found := sm.Get("client1"); found {
		t.Fatalf("client1 should have been deleted from manager")
	}
	if _, found := sm.Get("client2"); !found {
		t.Fatalf("client2 should still be in manager")
	}
	if _, found := sm.Get("client3"); !found {
		t.Fatalf("client3 should still be in manager")
	}
}

func TestInflightQueue_OutOfOrderAckMarkPubrelDrain(t *testing.T) {
	q := NewInflightQueue(4)

	for i := uint16(1); i <= 4; i++ {
		if err := q.Push(&InflightMessage{PacketID: i, ExpiryTime: time.Now().Add(time.Minute)}); err != nil {
			t.Fatalf("Push %d failed: %v", i, err)
		}
	}
	if err := q.Push(&InflightMessage{PacketID: 5}); err != ErrInflightFull {
		t.Fatalf("Expected ErrInflightFull, got %v", err)
	}

	// Ack out-of-order (non-head item 3 and 4) -> must immediately free capacity
	if _, ok := q.Ack(3); !ok {
		t.Fatalf("Ack(3) failed")
	}
	if _, ok := q.Ack(4); !ok {
		t.Fatalf("Ack(4) failed")
	}
	if q.Len() != 2 {
		t.Fatalf("Expected Len=2 after out-of-order acks, got %d", q.Len())
	}

	// Must be able to push 2 more messages immediately
	if err := q.Push(&InflightMessage{PacketID: 5}); err != nil {
		t.Fatalf("Push 5 failed after out-of-order ack: %v", err)
	}
	if err := q.Push(&InflightMessage{PacketID: 6}); err != nil {
		t.Fatalf("Push 6 failed after out-of-order ack: %v", err)
	}

	// MarkPubrel
	msg, ok := q.MarkPubrel(2)
	if !ok || !msg.PubrelSent {
		t.Fatalf("MarkPubrel(2) failed: ok=%v, msg=%+v", ok, msg)
	}
	if _, ok := q.MarkPubrel(999); ok {
		t.Fatalf("MarkPubrel(999) should return false")
	}

	// GetPending order should be [1, 2, 5, 6]
	pending := q.GetPending()
	if len(pending) != 4 || pending[0].PacketID != 1 || pending[1].PacketID != 2 || pending[2].PacketID != 5 || pending[3].PacketID != 6 {
		t.Fatalf("Unexpected pending order: %+v", pending)
	}

	// DrainAll empties queue and returns all items in order
	drained := q.DrainAll()
	if len(drained) != 4 || q.Len() != 0 {
		t.Fatalf("DrainAll mismatch: len=%d, q.Len=%d", len(drained), q.Len())
	}
	if err := q.Push(&InflightMessage{PacketID: 10}); err != nil {
		t.Fatalf("Push after DrainAll failed: %v", err)
	}
}

func TestSession_SubOptsAcquireAndRestore(t *testing.T) {
	sm := NewSessionManager()

	// AcquireSession with CleanStart=true, willPersist=true, expiry=60
	s1, present := sm.AcquireSession("dev1", true, true, 60)
	if present {
		t.Fatalf("Expected sessionPresent=false on initial acquire")
	}
	if s1.CleanSession || s1.ExpiryInterval != 60 {
		t.Fatalf("Unexpected session state: clean=%v, expiry=%d", s1.CleanSession, s1.ExpiryInterval)
	}

	opt := trie.SubOption{NoLocal: true, RetainAsPublished: true, RetainHandling: 1, SubscriptionID: 77}
	s1.AddSubscriptionOpt("telemetry/#", 2, opt)
	opts := s1.GetSubscriptionOpts()
	if got, ok := opts["telemetry/#"]; !ok || got != opt {
		t.Fatalf("Subscription option mismatch: got=%+v, ok=%v", got, ok)
	}
	subs := s1.GetSubscriptions()
	if subs["telemetry/#"] != 2 {
		t.Fatalf("Expected QoS 2, got %d", subs["telemetry/#"])
	}

	// Re-acquire with CleanStart=false resumes session
	s1.SetDisconnected(time.Now(), 60)
	s2, present := sm.AcquireSession("dev1", false, false, 0)
	if !present || s2 != s1 {
		t.Fatalf("Expected existing session to resume, present=%v", present)
	}
	if !s2.CleanSession || s2.ExpiryInterval != 0 {
		t.Fatalf("Expected updated CleanSession=true, ExpiryInterval=0; got clean=%v expiry=%d", s2.CleanSession, s2.ExpiryInterval)
	}

	// Re-acquire with CleanStart=true drops old session
	s3, present := sm.AcquireSession("dev1", true, true, 120)
	if present || s3 == s1 {
		t.Fatalf("Expected fresh session when CleanStart=true")
	}

	// RestoreSession reloads persisted session
	restored := NewSession("persisted-1", false)
	restored.SetDisconnected(time.Now(), 300)
	restored.AddSubscriptionOpt("cmd/+", 1, trie.SubOption{SubscriptionID: 5})
	sm.RestoreSession(restored)

	gotSess, found := sm.Get("persisted-1")
	if !found || gotSess != restored {
		t.Fatalf("Expected restored session to be retrievable")
	}
	if gotSess.GetSubscriptionOpts()["cmd/+"].SubscriptionID != 5 {
		t.Fatalf("Restored subscription option lost")
	}
}

