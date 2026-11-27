package pipeline

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestRuleEngine_Matching(t *testing.T) {
	rule := Rule{
		ID:           "test_rule",
		Enabled:      true,
		TopicFilters: []string{"telemetry/#", "sensor/+/temp", "alerts/critical"},
		Actions: []RuleAction{
			{
				BridgeID:    "bridge_kafka_default",
				TargetTopic: "dest_events",
				KeyStrategy: "client_id",
			},
		},
	}

	re := NewRuleEngine("", &rule)

	cases := []struct {
		topic   string
		matched bool
	}{
		{"telemetry", true},
		{"telemetry/v1/sensor1", true},
		{"sensor/001/temp", true},
		{"sensor/002/temp", true},
		{"sensor/001/voltage", false},
		{"alerts/critical", true},
		{"alerts/info", false},
		{"other/topic", false},
		{"$SYS/broker/uptime", false},
	}

	for _, c := range cases {
		recs := re.Evaluate("dev_123", c.topic, []byte("hello"), 1)
		got := len(recs) > 0
		if got != c.matched {
			t.Errorf("Topic %s: expected match=%v, got=%v", c.topic, c.matched, got)
		}
		for _, r := range recs {
			ReleaseRecord(r)
		}
	}
}

func TestRuleEngine_SysTopicIsolation(t *testing.T) {
	ruleAll := Rule{
		ID:           "rule_all",
		Enabled:      true,
		TopicFilters: []string{"#", "+/status"},
		Actions: []RuleAction{
			{BridgeID: "bridge_kafka_default", TargetTopic: "events", KeyStrategy: "client_id"},
		},
	}
	re := NewRuleEngine("", &ruleAll)

	if recs := re.Evaluate("c1", "$SYS/broker/clients", []byte("10"), 0); len(recs) != 0 {
		t.Fatalf("wildcard # / + must not match $SYS topic, got %d records", len(recs))
	}

	// Explicit $SYS/# rule must match $SYS topics
	_ = re.UpdateRule(Rule{
		ID:           "rule_sys",
		Enabled:      true,
		TopicFilters: []string{"$SYS/#"},
		Actions: []RuleAction{
			{BridgeID: "bridge_kafka_default", TargetTopic: "sys_events", KeyStrategy: "topic"},
		},
	})
	recs := re.Evaluate("c1", "$SYS/broker/clients", []byte("10"), 0)
	if len(recs) != 1 || recs[0].RuleID != "rule_sys" {
		t.Fatalf("explicit $SYS/# should match $SYS/broker/clients, got %+v", recs)
	}
	ReleaseRecord(recs[0])
}

func TestRuleEngine_MultiActionAndJSONEnvelope(t *testing.T) {
	rule := Rule{
		ID:            "multi_rule",
		Enabled:       true,
		TopicFilters:  []string{"devices/#"},
		PayloadFormat: "json_envelope",
		Actions: []RuleAction{
			{BridgeID: "bridge_a", TargetTopic: "topic_a", KeyStrategy: "client_id"},
			{BridgeID: "bridge_b", TargetTopic: "${topic}", KeyStrategy: "topic"},
		},
	}
	re := NewRuleEngine("", &rule)

	// Also add an enabled rule with empty Actions -> must be skipped cleanly
	_ = re.UpdateRule(Rule{
		ID:           "empty_actions",
		Enabled:      true,
		TopicFilters: []string{"#"},
		Actions:      nil,
	})

	recs := re.Evaluate("dev_42", "devices/temp", []byte("25.5"), 1)
	if len(recs) != 2 {
		t.Fatalf("expected 2 records for 2 actions, got %d", len(recs))
	}
	if recs[0].BridgeID != "bridge_a" || recs[0].RuleID != "multi_rule" || recs[0].Target != "topic_a" || string(recs[0].Key) != "dev_42" {
		t.Fatalf("unexpected record[0]: %+v", recs[0])
	}
	if recs[1].BridgeID != "bridge_b" || recs[1].RuleID != "multi_rule" || recs[1].Target != "devices.temp" || string(recs[1].Key) != "devices/temp" {
		t.Fatalf("unexpected record[1]: %+v", recs[1])
	}

	var env map[string]any
	if err := json.Unmarshal(recs[0].Value, &env); err != nil {
		t.Fatalf("expected valid json_envelope payload, got error: %v (%s)", err, string(recs[0].Value))
	}
	if env["client_id"] != "dev_42" || env["topic"] != "devices/temp" || env["payload"] != "25.5" {
		t.Fatalf("unexpected json_envelope fields: %v", env)
	}

	matched, _, _ := re.GetRuleCounters("multi_rule")
	if matched != 1 {
		t.Fatalf("expected matched=1, got %d", matched)
	}

	for _, r := range recs {
		ReleaseRecord(r)
	}
}

func TestRuleEngine_DisabledShortCircuit(t *testing.T) {
	rule := Rule{
		ID:           "test_rule",
		Enabled:      false,
		TopicFilters: []string{"#"},
		Actions: []RuleAction{
			{BridgeID: "bridge_kafka_default", TargetTopic: "dest"},
		},
	}

	re := NewRuleEngine("", &rule)
	recs := re.Evaluate("dev_1", "any/topic", []byte("data"), 0)
	if len(recs) != 0 {
		t.Fatalf("Expected 0 records when disabled, got %d", len(recs))
	}
}

func TestRuleEngine_PersistenceAndEmptyRespect(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "rule_test_*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	rulePath := filepath.Join(tmpDir, "data_integration.json")

	r1 := Rule{
		ID:           "r1",
		Enabled:      true,
		TopicFilters: []string{"iot/#"},
		Actions: []RuleAction{
			{
				BridgeID:    "bridge_kafka_default",
				TargetTopic: "iot_topic",
				KeyStrategy: "client_id",
			},
		},
	}

	re1 := NewRuleEngine(rulePath, &r1)
	if err := re1.UpdateRule(r1); err != nil {
		t.Fatal(err)
	}

	// Read from disk with new engine instance
	re2 := NewRuleEngine(rulePath, nil)
	rules := re2.GetRules()
	if len(rules) != 1 || rules[0].ID != "r1" || len(rules[0].TopicFilters) != 1 || rules[0].TopicFilters[0] != "iot/#" {
		t.Fatalf("Failed to recover rules from persistence: %+v", rules)
	}

	// Delete all rules and all bridges; restart must NOT resurrect defaults!
	if err := re2.DeleteRule("r1"); err != nil {
		t.Fatalf("DeleteRule failed: %v", err)
	}
	for _, b := range re2.GetBridges() {
		if err := re2.DeleteBridge(b.ID); err != nil {
			t.Fatalf("DeleteBridge(%s) failed: %v", b.ID, err)
		}
	}

	re3 := NewRuleEngine(rulePath, nil)
	if len(re3.GetRules()) != 0 {
		t.Fatalf("expected 0 rules after reload, got %+v", re3.GetRules())
	}
	if len(re3.GetBridges()) != 0 {
		t.Fatalf("expected 0 bridges after reload, got %+v", re3.GetBridges())
	}
}

func TestRuleEngine_LegacyMigrationAndUniqueIDs(t *testing.T) {
	tmpDir := t.TempDir()
	legacyPath := filepath.Join(tmpDir, "rules.json")
	legacyJSON := `[{"id":"legacy_1","enabled":true,"topic_filters":["sensors/#"],"target_topic":"legacy_topic","key_strategy":"topic","sink_type":"nats"}]`
	if err := os.WriteFile(legacyPath, []byte(legacyJSON), 0644); err != nil {
		t.Fatal(err)
	}

	re := NewRuleEngine(legacyPath, nil)
	rules := re.GetRules()
	if len(rules) != 1 || len(rules[0].Actions) != 1 {
		t.Fatalf("expected legacy rule migrated to Actions[0], got %+v", rules)
	}
	if rules[0].Actions[0].BridgeID != "bridge_nats_default" || rules[0].Actions[0].TargetTopic != "legacy_topic" {
		t.Fatalf("unexpected migrated action: %+v", rules[0].Actions[0])
	}

	// Empty ID generation must produce unique IDs
	_ = re.UpdateRule(Rule{Enabled: true, TopicFilters: []string{"a"}})
	_ = re.UpdateRule(Rule{Enabled: true, TopicFilters: []string{"b"}})
	if len(re.GetRules()) != 3 {
		t.Fatalf("expected 3 distinct rules after two empty-ID inserts, got %d", len(re.GetRules()))
	}

	_ = re.UpdateBridge(Bridge{Type: "kafka", Servers: []string{"127.0.0.1:9092"}})
	_ = re.UpdateBridge(Bridge{Type: "kafka", Servers: []string{"127.0.0.1:9093"}})
	if len(re.GetBridges()) != 5 {
		t.Fatalf("expected 5 bridges after two empty-ID inserts, got %d", len(re.GetBridges()))
	}
}

func TestRuleEngine_DeleteBridge_ConcurrentNoDeadlock(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "data_integration.json")
	re := NewRuleEngine(cfgPath, nil)

	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for j := 0; j < 20; j++ {
					id := fmt.Sprintf("b_%d_%d", worker, j)
					_ = re.UpdateBridge(Bridge{ID: id, Type: "kafka", Servers: []string{"127.0.0.1:9092"}})
					_ = re.GetBridges()
					if err := re.DeleteBridge(id); err != nil {
						t.Errorf("DeleteBridge(%s) error: %v", id, err)
					}
				}
			}(i)
		}
		wg.Wait()
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("DeleteBridge concurrent test deadlocked or timed out")
	}
}

func BenchmarkRuleEngine_Match(b *testing.B) {
	rule := Rule{
		ID:            "bench_rule",
		Enabled:       true,
		TopicFilters:  []string{"telemetry/#", "sensor/+/data"},
		PayloadFormat: "raw",
		Actions: []RuleAction{
			{
				BridgeID:    "bridge_kafka_default",
				TargetTopic: "bench_target",
				KeyStrategy: "client_id",
			},
		},
	}

	re := NewRuleEngine("", &rule)
	payload := []byte("bench_payload")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		recs := re.Evaluate("client_abc", "telemetry/device1/metrics", payload, 0)
		for _, r := range recs {
			ReleaseRecord(r)
		}
	}
}

func TestRuleEngine_JSONEnvelopeNonUTF8Base64(t *testing.T) {
	re := NewRuleEngine("", &Rule{
		ID:            "bin_env",
		Enabled:       true,
		TopicFilters:  []string{"bin/#"},
		PayloadFormat: "json_envelope",
		Actions:       []RuleAction{{BridgeID: "bridge_kafka_default", TargetTopic: "bin.t"}},
	})

	binPayload := []byte{0xff, 0xfe, 0x00, 0x80, 0xde, 0xad}
	recs := re.Evaluate("c1", "bin/raw", binPayload, 1)
	if len(recs) != 1 {
		t.Fatalf("expected 1 record, got %d", len(recs))
	}
	defer ReleaseRecord(recs[0])

	var env map[string]any
	if err := json.Unmarshal(recs[0].Value, &env); err != nil {
		t.Fatalf("invalid json envelope: %v", err)
	}
	b64, ok := env["payload_b64"].(string)
	if !ok {
		t.Fatalf("expected payload_b64 for non-UTF-8 payload, got %v", env)
	}
	decoded, err := base64.StdEncoding.DecodeString(b64)
	if err != nil || !bytes.Equal(decoded, binPayload) {
		t.Fatalf("base64 roundtrip mismatch: got %x want %x err=%v", decoded, binPayload, err)
	}
}

func TestRuleEngine_ConcurrentRecompile(t *testing.T) {
	re := NewRuleEngine("", nil)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			_ = re.UpdateRule(Rule{
				ID:           "rule_default",
				Enabled:      i%2 == 0,
				TopicFilters: []string{"t/#"},
				Actions:      []RuleAction{{BridgeID: "bridge_kafka_default", TargetTopic: "t"}},
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			recs := re.Evaluate("c", "t/1", []byte("x"), 0)
			for _, r := range recs {
				ReleaseRecord(r)
			}
		}
	}()
	wg.Wait()
}
