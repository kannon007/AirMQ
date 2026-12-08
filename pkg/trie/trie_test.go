package trie

import (
	"fmt"
	"testing"
)

func TestTopicTreeBasic(t *testing.T) {
	tree := NewTopicTree()

	tree.Subscribe("sensor/temperature/living", "client1", 0)
	tree.Subscribe("sensor/+/living", "client2", 1)
	tree.Subscribe("sensor/#", "client3", 2)
	tree.Subscribe("#", "client4", 0)

	// Publish to sensor/temperature/living: should match all 4 clients
	subs := tree.Match("sensor/temperature/living")
	if len(subs) != 4 {
		t.Fatalf("Expected 4 subscribers, got %d", len(subs))
	}

	matchMap := make(map[string]byte)
	for _, s := range subs {
		matchMap[s.ClientID] = s.QoS
	}

	if matchMap["client1"] != 0 || matchMap["client2"] != 1 || matchMap["client3"] != 2 || matchMap["client4"] != 0 {
		t.Errorf("Unexpected QoS values: %+v", matchMap)
	}

	// Publish to sensor/humidity/living: client1 shouldn't match, but 2, 3, 4 should
	subs2 := tree.Match("sensor/humidity/living")
	if len(subs2) != 3 {
		t.Fatalf("Expected 3 subscribers, got %d", len(subs2))
	}

	// Publish to other/status: only '#' (client4) matches
	subs3 := tree.Match("other/status")
	if len(subs3) != 1 || subs3[0].ClientID != "client4" {
		t.Fatalf("Expected client4 only, got %+v", subs3)
	}

	// Test Unsubscribe
	tree.Unsubscribe("sensor/temperature/living", "client1")
	subsAfter := tree.Match("sensor/temperature/living")
	if len(subsAfter) != 3 {
		t.Fatalf("Expected 3 subscribers after unsub, got %d", len(subsAfter))
	}
}

func TestSharedSubscriptions(t *testing.T) {
	tree := NewTopicTree()

	// Two clients in the same shared group "workers"
	tree.Subscribe("$share/workers/tasks/#", "worker-1", 1)
	tree.Subscribe("$share/workers/tasks/#", "worker-2", 1)

	// One regular independent subscriber
	tree.Subscribe("tasks/#", "auditor", 0)

	counts := map[string]int{"worker-1": 0, "worker-2": 0, "auditor": 0}

	// Publish 100 messages to tasks/job/1
	for i := 0; i < 100; i++ {
		matched := tree.Match("tasks/job/1")
		if len(matched) != 2 {
			t.Fatalf("Expected exactly 2 subscribers (1 shared + 1 auditor), got %d", len(matched))
		}
		for _, m := range matched {
			counts[m.ClientID]++
		}
	}

	// Auditor must have received all 100
	if counts["auditor"] != 100 {
		t.Errorf("Auditor expected 100 messages, got %d", counts["auditor"])
	}

	// Shared workers should share evenly (50 each in round-robin)
	if counts["worker-1"] != 50 || counts["worker-2"] != 50 {
		t.Errorf("Shared workers not balanced: %+v", counts)
	}
}

func TestRouter_AllDataWildcardAndShared(t *testing.T) {
	router := NewRouter()

	// 1. Regular subscriber to ALL data: '#'
	router.Subscribe("#", "all-data-consumer", 1)

	// 2. Shared subscription subscribers for backend service cluster: '$share/backend/#'
	router.Subscribe("$share/backend/#", "srv-node-1", 1)
	router.Subscribe("$share/backend/#", "srv-node-2", 1)

	counts := map[string]int{
		"all-data-consumer": 0,
		"srv-node-1":        0,
		"srv-node-2":        0,
	}

	testTopics := []string{
		"device/sensor/temperature",
		"factory/machine/status",
		"cars/telemetry/speed",
		"alerts/fire",
		"orders/payment/success",
		"home/living_room/light",
	}

	for _, top := range testTopics {
		matched := router.Match(top)
		// Should match 2: all-data-consumer + exactly 1 of the shared nodes
		if len(matched) != 2 {
			t.Fatalf("Topic %s expected 2 subscribers, got %d: %+v", top, len(matched), matched)
		}
		for _, m := range matched {
			counts[m.ClientID]++
		}
	}

	// all-data-consumer should receive every single message (6/6)
	if counts["all-data-consumer"] != len(testTopics) {
		t.Errorf("all-data-consumer expected %d messages, got %d", len(testTopics), counts["all-data-consumer"])
	}

	// Shared cluster should balance the 6 messages across the 2 nodes
	if counts["srv-node-1"]+counts["srv-node-2"] != len(testTopics) {
		t.Errorf("Shared nodes sum mismatch: srv-1=%d, srv-2=%d", counts["srv-node-1"], counts["srv-node-2"])
	}
	if counts["srv-node-1"] == 0 || counts["srv-node-2"] == 0 {
		t.Errorf("Shared nodes should both receive messages, got: %+v", counts)
	}
}

func TestTopicTree_DollarSystemTopic_WildcardIsolation(t *testing.T) {
	tree := NewTopicTree()

	// Sub1 subscribes to '#' (global wildcard)
	tree.Subscribe("#", "wildcard-sub", 1)
	// Sub2 subscribes to '+/+' (single level wildcards)
	tree.Subscribe("+/+", "plus-sub", 1)
	// Sub3 explicitly subscribes to '$SYS/#'
	tree.Subscribe("$SYS/#", "sys-sub", 1)

	// 1. Publishing to a $SYS topic: only Sub3 should match!
	matchedSys := tree.Match("$SYS/broker/uptime")
	if len(matchedSys) != 1 || matchedSys[0].ClientID != "sys-sub" {
		t.Fatalf("Expected only sys-sub for $SYS topic, got: %+v", matchedSys)
	}

	// 2. Publishing to normal topic: Sub1 and Sub2 should match, Sub3 must not!
	matchedNormal := tree.Match("sensor/temp")
	if len(matchedNormal) != 2 {
		t.Fatalf("Expected 2 subscribers for sensor/temp, got: %d", len(matchedNormal))
	}
	foundSys := false
	for _, m := range matchedNormal {
		if m.ClientID == "sys-sub" {
			foundSys = true
		}
	}
	if foundSys {
		t.Fatalf("sys-sub should not match normal topic sensor/temp")
	}
}

func TestTrie_OverlappingSubIDsAndSharedMerge(t *testing.T) {
	router := NewRouter()

	// Overlapping subscriptions for same client with different SubscriptionIDs
	router.Subscribe("devices/+/temp", "c1", 0, SubOption{SubscriptionID: 11, NoLocal: true, RetainAsPublished: false})
	router.Subscribe("devices/#", "c1", 2, SubOption{SubscriptionID: 22, NoLocal: true, RetainAsPublished: true})

	// Shared group where c1 is ALSO a member, plus c2 (offline) and c3 (online)
	router.Subscribe("$share/g/devices/+/temp", "c1", 1, SubOption{SubscriptionID: 33, NoLocal: false})
	router.Subscribe("$share/g/devices/+/temp", "c2", 1, SubOption{SubscriptionID: 44})

	online := map[string]bool{"c1": true, "c2": false}
	isOnline := func(cid string) bool { return online[cid] }

	matched := router.MatchWithFilter("devices/room1/temp", isOnline)
	if len(matched) != 2 {
		t.Fatalf("Expected 2 deliveries for c1 (1 merged normal + 1 shared group g), got %d: %+v", len(matched), matched)
	}
	var normalSub, sharedSub Subscriber
	var foundNormal, foundShared bool
	for _, m := range matched {
		if m.ClientID != "c1" {
			t.Fatalf("Expected c1, got %s", m.ClientID)
		}
		if m.ShareGroup == "" {
			normalSub = m
			foundNormal = true
		} else if m.ShareGroup == "g" {
			sharedSub = m
			foundShared = true
		}
	}
	if !foundNormal || !foundShared {
		t.Fatalf("Expected both normal and shared(g) deliveries for c1, got %+v", matched)
	}
	if normalSub.QoS != 2 {
		t.Errorf("Expected merged normal QoS=2, got %d", normalSub.QoS)
	}
	if !normalSub.RetainAsPublished {
		t.Errorf("Expected RetainAsPublished=true after || merge")
	}
	if !normalSub.NoLocal {
		t.Errorf("Expected normal NoLocal=true after && merge of two NoLocal=true subs")
	}
	if len(normalSub.MatchedSubIDs) != 2 {
		t.Fatalf("Expected 2 MatchedSubIDs (11,22) on normal sub, got %v", normalSub.MatchedSubIDs)
	}
	if sharedSub.QoS != 1 || sharedSub.NoLocal || len(sharedSub.MatchedSubIDs) != 1 || sharedSub.MatchedSubIDs[0] != 33 {
		t.Fatalf("Unexpected shared sub: %+v", sharedSub)
	}
}

func TestTrie_SharedOnlineFilterRoundRobin(t *testing.T) {
	tree := NewTopicTree()
	tree.Subscribe("$share/pool/jobs/+", "w1", 1)
	tree.Subscribe("$share/pool/jobs/+", "w2", 1)
	tree.Subscribe("$share/pool/jobs/+", "w3", 1)

	// w2 is offline; round-robin must only pick w1 and w3
	isOnline := func(cid string) bool { return cid != "w2" }
	counts := map[string]int{}
	for i := 0; i < 20; i++ {
		subs := tree.MatchWithFilter("jobs/build", isOnline)
		if len(subs) != 1 {
			t.Fatalf("Expected 1 subscriber, got %d", len(subs))
		}
		counts[subs[0].ClientID]++
	}
	if counts["w2"] != 0 {
		t.Fatalf("Offline member w2 should not be selected when online members exist, got %+v", counts)
	}
	if counts["w1"] != 10 || counts["w3"] != 10 {
		t.Fatalf("Expected even split across online members w1/w3, got %+v", counts)
	}

	// If all are offline, falls back to round-robin across all members
	allOffline := func(string) bool { return false }
	fallbackCounts := map[string]int{}
	for i := 0; i < 9; i++ {
		subs := tree.MatchWithFilter("jobs/build", allOffline)
		if len(subs) != 1 {
			t.Fatalf("Expected 1 fallback subscriber, got %d", len(subs))
		}
		fallbackCounts[subs[0].ClientID]++
	}
	if fallbackCounts["w1"] != 3 || fallbackCounts["w2"] != 3 || fallbackCounts["w3"] != 3 {
		t.Fatalf("Expected fallback round-robin across all members, got %+v", fallbackCounts)
	}
}

func TestRouter_WildcardFastPathRecomputeAndSharedCursorPrune(t *testing.T) {
	r := NewRouter()
	r.Subscribe("exact/topic", "c1", 1)
	if r.tree.HasSubscriptions() {
		t.Fatalf("expected tree.HasSubscriptions()=false for exact subscription")
	}

	// Add wildcard subscription
	r.Subscribe("sensor/+", "c2", 1)
	if !r.tree.HasSubscriptions() {
		t.Fatalf("expected tree.HasSubscriptions()=true after wildcard subscribe")
	}
	// Duplicate subscribe + bogus unsubscribe must not underflow
	r.Subscribe("sensor/+", "c2", 2)
	r.Unsubscribe("nonexistent/+", "c9")
	if !r.tree.HasSubscriptions() {
		t.Fatalf("expected tree.HasSubscriptions()=true after nonexistent unsubscribe")
	}

	// Removing actual wildcard drops wildcard count to 0 and restores fast path
	r.Unsubscribe("sensor/+", "c2")
	if r.tree.HasSubscriptions() {
		t.Fatalf("expected tree.HasSubscriptions()=false after last wildcard unsubscribed")
	}
	matched := r.Match("exact/topic")
	if len(matched) != 1 || matched[0].ClientID != "c1" {
		t.Fatalf("expected fast-path exact match for c1, got %+v", matched)
	}

	// Shared cursor pruning on TopicTree
	r.Subscribe("$share/grpA/a/+", "w1", 1)
	r.Subscribe("$share/grpA/a/+", "w2", 1)
	r.Subscribe("$share/grpA/b/+", "w1", 1)
	_ = r.Match("a/1")
	if _, ok := r.tree.sharedCursors.Load("grpA"); !ok {
		t.Fatalf("expected sharedCursor for grpA to exist")
	}

	// Removing w1 & w2 from a/+ still leaves w1 on b/+
	r.Unsubscribe("$share/grpA/a/+", "w1")
	r.Unsubscribe("$share/grpA/a/+", "w2")
	if _, ok := r.tree.sharedCursors.Load("grpA"); !ok {
		t.Fatalf("expected sharedCursor for grpA to remain while b/+ has member")
	}

	// Removing last member of grpA prunes sharedCursors entry
	r.Unsubscribe("$share/grpA/b/+", "w1")
	if _, ok := r.tree.sharedCursors.Load("grpA"); ok {
		t.Fatalf("expected sharedCursor for grpA to be pruned when empty")
	}
	if r.tree.HasSubscriptions() {
		t.Fatalf("expected tree.HasSubscriptions()=false after all shared/wildcard subs removed")
	}
}

func BenchmarkTopicTreeMatch(b *testing.B) {
	tree := NewTopicTree()
	// Seed 1000 subscriptions
	for i := 0; i < 1000; i++ {
		tree.Subscribe("sensor/+/reading", "c1", 1)
		tree.Subscribe("sensor/temperature/#", "c2", 2)
		tree.Subscribe("device/status", "c3", 0)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tree.Match("sensor/temperature/reading")
	}
}

func BenchmarkRouterFastPath(b *testing.B) {
	router := NewRouter()
	for i := 0; i < 1000; i++ {
		topic := fmt.Sprintf("device/sensor/%d", i)
		router.Subscribe(topic, "sub_client_1", 0)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = router.Match("device/sensor/500")
	}
}

func BenchmarkRouterMatchBytes(b *testing.B) {
	router := NewRouter()
	for i := 0; i < 1000; i++ {
		topic := fmt.Sprintf("device/sensor/%d", i)
		router.Subscribe(topic, "sub_client_1", 0)
	}
	rawTopic := []byte("device/sensor/500")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = router.MatchBytes(rawTopic)
	}
}

func TestRouter_EdgeSlashesAndConcurrentRace(t *testing.T) {
	r := NewRouter()
	r.Subscribe("/#", "slash-hash", 0)
	r.Subscribe("/+", "slash-plus", 0)
	r.Subscribe("a/b/#", "ab-hash", 1)
	r.Subscribe("a/", "a-trailing", 0)

	if subs := r.Match("/foo"); len(subs) != 2 {
		t.Fatalf("expected /foo to match /# and /+, got %+v", subs)
	}
	if subs := r.Match("a/b"); len(subs) != 1 || subs[0].ClientID != "ab-hash" {
		t.Fatalf("expected a/b to match a/b/#, got %+v", subs)
	}
	if subs := r.Match("a/"); len(subs) != 1 || subs[0].ClientID != "a-trailing" {
		t.Fatalf("expected a/ to match a/, got %+v", subs)
	}
	if !TopicFilterMatches("a/b/#", "a/b") || !TopicFilterMatches("/#", "/foo") || TopicFilterMatches("#", "$SYS/x") {
		t.Fatalf("TopicFilterMatches edge check failed")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 500; i++ {
			t := fmt.Sprintf("sensors/zone-%d/temp", i%32)
			r.Subscribe(t, "c-race", 0)
			r.Subscribe("sensors/+/temp", "c-wild", 1)
			r.Unsubscribe(t, "c-race")
			if i%10 == 0 {
				r.Unsubscribe("sensors/+/temp", "c-wild")
			}
		}
	}()
	var scratch [16]Subscriber
	for i := 0; i < 2000; i++ {
		_ = r.MatchInto("sensors/zone-3/temp", scratch[:0], nil)
	}
	<-done
}

func BenchmarkRouter_MatchInto_Wildcard(b *testing.B) {
	router := NewRouter()
	router.Subscribe("sensor/+/reading", "c1", 1)
	router.Subscribe("sensor/temperature/#", "c2", 2)
	router.Subscribe("device/status", "c3", 0)

	var scratch [16]Subscriber
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = router.MatchInto("sensor/temperature/reading", scratch[:0], nil)
	}
}

func TestRouter_DualSharedGroupDelivery(t *testing.T) {
	r := NewRouter()
	r.Subscribe("$share/gA/orders/created", "c1", 1, SubOption{SubscriptionID: 101})
	r.Subscribe("$share/gB/orders/created", "c1", 2, SubOption{SubscriptionID: 202})

	matched := r.Match("orders/created")
	if len(matched) != 2 {
		t.Fatalf("expected 2 separate deliveries for c1 across gA and gB, got %d: %+v", len(matched), matched)
	}
	seen := map[string]Subscriber{}
	for _, m := range matched {
		if m.ClientID != "c1" {
			t.Fatalf("unexpected client %s", m.ClientID)
		}
		seen[m.ShareGroup] = m
	}
	if subA, ok := seen["gA"]; !ok || subA.QoS != 1 || len(subA.MatchedSubIDs) != 1 || subA.MatchedSubIDs[0] != 101 {
		t.Fatalf("unexpected gA delivery: %+v", subA)
	}
	if subB, ok := seen["gB"]; !ok || subB.QoS != 2 || len(subB.MatchedSubIDs) != 1 || subB.MatchedSubIDs[0] != 202 {
		t.Fatalf("unexpected gB delivery: %+v", subB)
	}
}

func TestRouter_NoLocalAndSharedSubIDIsolation(t *testing.T) {
	r := NewRouter()
	// Exact normal sub with NoLocal=true and SubID=10
	r.Subscribe("telemetry/room1", "c1", 1, SubOption{NoLocal: true, SubscriptionID: 10})
	// Wildcard normal sub with NoLocal=false and SubID=20
	r.Subscribe("telemetry/+", "c1", 1, SubOption{NoLocal: false, SubscriptionID: 20})
	// Shared sub for same client with SubID=30
	r.Subscribe("$share/workers/telemetry/+", "c1", 1, SubOption{NoLocal: false, SubscriptionID: 30})

	// When c1 is the publisher, exact NoLocal sub (SubID=10) must be filtered BEFORE merge.
	var scratch [8]Subscriber
	matched := r.MatchForSenderInto("telemetry/room1", "c1", scratch[:0], nil)
	if len(matched) != 2 {
		t.Fatalf("expected 2 deliveries (normal + shared), got %d: %+v", len(matched), matched)
	}
	for _, m := range matched {
		if m.ShareGroup == "" {
			if len(m.MatchedSubIDs) != 1 || m.MatchedSubIDs[0] != 20 {
				t.Fatalf("blocked NoLocal SubID=10 polluted normal MatchedSubIDs: %v", m.MatchedSubIDs)
			}
		} else if m.ShareGroup == "workers" {
			if len(m.MatchedSubIDs) != 1 || m.MatchedSubIDs[0] != 30 {
				t.Fatalf("blocked NoLocal SubID=10 polluted shared MatchedSubIDs: %v", m.MatchedSubIDs)
			}
		} else {
			t.Fatalf("unexpected ShareGroup %q", m.ShareGroup)
		}
	}

	// If c1 ONLY has NoLocal normal sub + shared sub, only shared sub is delivered with SubID=30.
	r.Unsubscribe("telemetry/+", "c1")
	matched2 := r.MatchForSenderInto("telemetry/room1", "c1", scratch[:0], nil)
	if len(matched2) != 1 || matched2[0].ShareGroup != "workers" || len(matched2[0].MatchedSubIDs) != 1 || matched2[0].MatchedSubIDs[0] != 30 {
		t.Fatalf("expected only shared delivery with SubID=30, got %+v", matched2)
	}
}

func TestRouter_5000OverlappingWildcardMerge(t *testing.T) {
	const n = 5000
	r := NewRouter()
	for i := 0; i < n; i++ {
		cid := fmt.Sprintf("client-%05d", i)
		r.Subscribe("fleet/zone1/telemetry", cid, 0, SubOption{SubscriptionID: 1})
		r.Subscribe("fleet/+/telemetry", cid, 1, SubOption{SubscriptionID: 2})
		r.Subscribe("fleet/#", cid, 2, SubOption{SubscriptionID: 3, RetainAsPublished: true})
	}

	matched := r.Match("fleet/zone1/telemetry")
	if len(matched) != n {
		t.Fatalf("expected %d merged subscribers, got %d", n, len(matched))
	}
	for _, m := range matched {
		if m.QoS != 2 || !m.RetainAsPublished || len(m.MatchedSubIDs) != 3 {
			t.Fatalf("unexpected merged subscriber %+v", m)
		}
	}
}

func TestRouter_MatchSliceIsolation(t *testing.T) {
	r := NewRouter()
	r.Subscribe("isolated/topic", "c1", 1)
	r.Subscribe("isolated/topic", "c2", 2)

	res1 := r.Match("isolated/topic")
	if len(res1) != 2 {
		t.Fatalf("expected 2 subscribers, got %d", len(res1))
	}
	// Mutate returned slice heavily
	res1[0] = Subscriber{ClientID: "corrupted", QoS: 99}
	res1[1] = Subscriber{ClientID: "corrupted2", QoS: 99}

	res2 := r.MatchBytes([]byte("isolated/topic"))
	if len(res2) != 2 {
		t.Fatalf("expected 2 subscribers on MatchBytes, got %d", len(res2))
	}
	for _, m := range res2 {
		if m.ClientID == "corrupted" || m.ClientID == "corrupted2" {
			t.Fatalf("internal shard slice was mutated by caller: %+v", res2)
		}
	}
	res2[0].ClientID = "mutated-bytes"

	res3 := r.MatchWithFilter("isolated/topic", nil)
	for _, m := range res3 {
		if m.ClientID == "mutated-bytes" {
			t.Fatalf("internal shard slice was mutated via MatchBytes: %+v", res3)
		}
	}
}
