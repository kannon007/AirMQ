package session

import (
	"sync"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/trie"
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

func TestPacketIDAllocator_ReleaseZeroIgnored(t *testing.T) {
	alloc := NewPacketIDAllocator()
	if !alloc.IsInUse(0) {
		t.Fatalf("expected ID 0 to be reserved initially")
	}
	alloc.Release(0)
	if !alloc.IsInUse(0) {
		t.Fatalf("Release(0) must not clear reserved bit 0")
	}
	for i := 0; i < 10; i++ {
		id, err := alloc.Allocate()
		if err != nil {
			t.Fatalf("Allocate failed: %v", err)
		}
		if id == 0 {
			t.Fatalf("Allocate must never return 0")
		}
	}
}

func TestSession_GenerationGuardsAndQoS2Pending(t *testing.T) {
	sm := NewSessionManager()
	sess, _ := sm.GetOrSet("gen-client", false)
	sess.SetGeneration(42)
	if sess.GetGeneration() != 42 {
		t.Fatalf("expected generation 42, got %d", sess.GetGeneration())
	}

	// Wrong generation must not disconnect or delete
	if sess.SetDisconnectedIfGen(41) {
		t.Fatalf("SetDisconnectedIfGen with stale generation should return false")
	}
	if !sess.IsConnected {
		t.Fatalf("session should still be connected after stale SetDisconnectedIfGen")
	}
	if sm.DeleteIfGen("gen-client", 41) {
		t.Fatalf("DeleteIfGen with stale generation should return false")
	}
	if _, ok := sm.Get("gen-client"); !ok {
		t.Fatalf("session should still exist after stale DeleteIfGen")
	}

	// Matching generation disconnects and deletes
	if !sess.SetDisconnectedIfGen(42) {
		t.Fatalf("SetDisconnectedIfGen with matching generation should return true")
	}
	if sess.IsConnected {
		t.Fatalf("session should be disconnected")
	}
	if !sm.DeleteIfGen("gen-client", 42) {
		t.Fatalf("DeleteIfGen with matching generation should return true")
	}
	if _, ok := sm.Get("gen-client"); ok {
		t.Fatalf("session should be deleted")
	}

	// Export / Restore QoS2Inflight
	s2 := NewSession("qos2-client", false)
	s2.AddQoS2Incoming(10, &protocol.PublishPacket{Topic: "a", PacketID: 10})
	s2.AddQoS2Incoming(3, &protocol.PublishPacket{Topic: "b", PacketID: 3})
	exported := s2.ExportQoS2Inflight()
	if len(exported) != 2 || exported[0] != 3 || exported[1] != 10 {
		t.Fatalf("unexpected exported QoS2 IDs: %v", exported)
	}
	s2Restored := NewSession("qos2-client", false)
	s2Restored.RestoreQoS2Inflight(exported)
	if _, ok := s2Restored.ReleaseQoS2Incoming(3); !ok {
		t.Fatalf("expected restored QoS2 ID 3 to be present")
	}
	if _, ok := s2Restored.ReleaseQoS2Incoming(10); !ok {
		t.Fatalf("expected restored QoS2 ID 10 to be present")
	}

	// PendingOutbound bounded queue (cap 1024)
	for i := 0; i < MaxPendingOutbound; i++ {
		if !s2.EnqueuePending(&protocol.PublishPacket{Topic: "p", QoS: protocol.QoS1}) {
			t.Fatalf("EnqueuePending failed at %d", i)
		}
	}
	if s2.EnqueuePending(&protocol.PublishPacket{Topic: "overflow", QoS: protocol.QoS1}) {
		t.Fatalf("expected EnqueuePending to reject when cap (%d) is reached", MaxPendingOutbound)
	}
	batch1, hasMore := s2.DequeuePending(500)
	if len(batch1) != 500 || !hasMore {
		t.Fatalf("expected 500 dequeued with hasMore=true, got len=%d hasMore=%v", len(batch1), hasMore)
	}
	batch2, hasMore := s2.DequeuePending(1000)
	if len(batch2) != MaxPendingOutbound-500 || hasMore {
		t.Fatalf("expected %d dequeued with hasMore=false, got len=%d hasMore=%v", MaxPendingOutbound-500, len(batch2), hasMore)
	}
	batch3, hasMore := s2.DequeuePending(10)
	if len(batch3) != 0 || hasMore {
		t.Fatalf("expected empty dequeue, got len=%d hasMore=%v", len(batch3), hasMore)
	}
}

func TestInflightQueue_RetransmitSnapshotRestoreAndAckMatching(t *testing.T) {
	q := NewInflightQueue(16)
	now := time.Now()

	m1 := &InflightMessage{
		PacketID:   1,
		Packet:     &protocol.PublishPacket{Topic: "t/1", Payload: []byte("p1"), QoS: 1, PacketID: 1},
		LastSentAt: now.Add(-10 * time.Second).UnixNano(),
	}
	m2 := &InflightMessage{
		PacketID:   2,
		Packet:     &protocol.PublishPacket{Topic: "t/2", Payload: []byte("p2"), QoS: 2, PacketID: 2},
		LastSentAt: now.Add(-1 * time.Second).UnixNano(),
	}
	if err := q.Push(m1); err != nil {
		t.Fatalf("Push m1: %v", err)
	}
	if err := q.Push(m2); err != nil {
		t.Fatalf("Push m2: %v", err)
	}

	due := q.DueForRetransmit(now, 5*time.Second)
	if len(due) != 1 || due[0].PacketID != 1 {
		t.Fatalf("expected only pid 1 due for retransmit, got %+v", due)
	}
	if due[0].LastSentAt != now.UnixNano() {
		t.Fatalf("expected LastSentAt updated to %d, got %d", now.UnixNano(), due[0].LastSentAt)
	}
	// Second call immediately should yield nothing
	if due2 := q.DueForRetransmit(now, 5*time.Second); len(due2) != 0 {
		t.Fatalf("expected 0 due immediately after retransmit, got %d", len(due2))
	}

	// AckMatching checks state
	if _, ok := q.AckMatching(2, InflightPubrel); ok {
		t.Fatalf("AckMatching(2, InflightPubrel) should fail while PubrelSent=false")
	}
	q.MarkPubrel(2)
	if _, ok := q.AckMatching(2, InflightPublish); ok {
		t.Fatalf("AckMatching(2, InflightPublish) should fail after MarkPubrel")
	}

	// Snapshot + Restore roundtrip
	snap := q.Snapshot()
	if len(snap) != 2 {
		t.Fatalf("expected 2 in snapshot, got %d", len(snap))
	}
	q2 := NewInflightQueue(16)
	q2.Restore(snap)
	if q2.Len() != 2 {
		t.Fatalf("expected 2 after Restore, got %d", q2.Len())
	}
	if acked, ok := q2.AckMatching(2, InflightPubrel); !ok || acked.PacketID != 2 {
		t.Fatalf("expected AckMatching(2, InflightPubrel) to succeed on restored queue")
	}
}

