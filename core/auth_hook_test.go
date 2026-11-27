package core_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/core"
	"github.com/kannon007/AirMQ/pkg/protocol"
)

// aclHook implements custom ACL rules:
// - devA can only subscribe and publish to "devices/devA/#"
// - devB can only subscribe and publish to "devices/devB/#"
type aclHook struct {
	core.BaseHook
}

func (h *aclHook) Name() string { return "DeviceACLHook" }

func (h *aclHook) OnAuthorize(ctx *core.ClientContext, action core.AuthAction, topic string) (bool, error) {
	prefix := fmt.Sprintf("devices/%s/", ctx.ClientID)
	if strings.HasPrefix(topic, prefix) || topic == strings.TrimSuffix(prefix, "/") {
		return true, nil
	}
	return false, nil
}

// retainedReplayACLHook allows wildcard subscription to "devices/+/state" so SUBSCRIBE succeeds,
// while restricting per-topic retained message replay and publish strictly to each device's own topic.
type retainedReplayACLHook struct {
	core.BaseHook
}

func (h *retainedReplayACLHook) Name() string { return "RetainedReplayACLHook" }

func (h *retainedReplayACLHook) OnAuthorize(ctx *core.ClientContext, action core.AuthAction, topic string) (bool, error) {
	if action == core.AuthActionSubscribe && topic == "devices/+/state" {
		return true, nil
	}
	expectedPrefix := fmt.Sprintf("devices/%s/", ctx.ClientID)
	return strings.HasPrefix(topic, expectedPrefix), nil
}

// TestIssue1_SubscribeAuthorization_CrossDeviceLeak verifies Issue 1:
// OnAuthorize is called during SUBSCRIBE. Unauthorized subscriptions are rejected with 0x80 (MQTT 3.1.1)
// or 0x87 (MQTT 5.0), and cross-device telemetry is NEVER leaked.
func TestIssue1_SubscribeAuthorization_CrossDeviceLeak(t *testing.T) {
	gnetAddr, dialAddr := allocFreeTCPAddr(t)
	b, err := core.NewBroker(
		core.WithTCP(gnetAddr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
		core.WithHook(&aclHook{}),
	)
	if err != nil {
		t.Fatalf("Failed to initialize broker: %v", err)
	}

	startBrokerAndWait(t, b, dialAddr)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = b.Stop(ctx)
	}()

	// 1. Client A (devA) connects with MQTT 3.1.1
	connA, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("devA failed to connect: %v", err)
	}
	defer connA.Close()

	sendConnect(t, connA, "devA", protocol.V311)
	readConnack(t, connA, protocol.V311)

	// 2. Client A attempts to subscribe to devB's private topic: "devices/devB/#"
	sendPacket(t, connA, &protocol.SubscribePacket{
		PacketID: 10,
		Topics:   []protocol.TopicSub{{Topic: "devices/devB/#", QoS: 0}},
	})

	suback := readSuback(t, connA, protocol.V311)
	if len(suback.ReturnCodes) != 1 || suback.ReturnCodes[0] != 0x80 {
		t.Fatalf("Expected SUBACK return code 0x80 (failure), got: 0x%x", suback.ReturnCodes)
	}

	// 3. Client B (devB) connects with MQTT 5.0
	connB, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("devB failed to connect: %v", err)
	}
	defer connB.Close()

	sendConnect(t, connB, "devB", protocol.V50)
	readConnack(t, connB, protocol.V50)

	sendPacket(t, connB, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      20,
		Topics:        []protocol.TopicSub{{Topic: "devices/devA/#", QoS: 1}},
	})

	subackB := readSuback(t, connB, protocol.V50)
	if len(subackB.ReturnCodes) != 1 || subackB.ReturnCodes[0] != protocol.ReasonNotAuthorized {
		t.Fatalf("Expected SUBACK return code 0x87 (ReasonNotAuthorized), got: 0x%x", subackB.ReturnCodes)
	}

	// 4. devB publishes telemetry to "devices/devB/telemetry"; devA must NEVER receive it.
	sendPacket(t, connB, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "devices/devB/telemetry",
		Payload:       []byte(`{"temperature":25}`),
		QoS:           0,
	})

	assertNoData(t, connA, 200*time.Millisecond)
}

// TestIssue1_PublishAuthorization verifies Issue 1:
// OnAuthorize is called during PUBLISH. Unauthorized publishes are blocked, and for QoS 1 in MQTT 5.0,
// broker returns PUBACK with ReasonNotAuthorized (0x87).
func TestIssue1_PublishAuthorization(t *testing.T) {
	gnetAddr, dialAddr := allocFreeTCPAddr(t)
	b, err := core.NewBroker(
		core.WithTCP(gnetAddr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
		core.WithHook(&aclHook{}),
	)
	if err != nil {
		t.Fatalf("Failed to initialize broker: %v", err)
	}

	startBrokerAndWait(t, b, dialAddr)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = b.Stop(ctx)
	}()

	connA, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("devA failed to connect: %v", err)
	}
	defer connA.Close()

	sendConnect(t, connA, "devA", protocol.V50)
	readConnack(t, connA, protocol.V50)

	sendPacket(t, connA, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		PacketID:      101,
		Topic:         "devices/devB/cmd",
		Payload:       []byte(`{"command":"reboot"}`),
		QoS:           1,
	})

	puback := readPuback(t, connA, protocol.V50)
	if puback.PacketID != 101 || puback.ReasonCode != protocol.ReasonNotAuthorized {
		t.Fatalf("Expected PUBACK with ReasonNotAuthorized (0x87), got code: 0x%x", puback.ReasonCode)
	}
}

// TestIssue2_RetainedMessageReplay_Authorization verifies Issue 2:
// Retained messages matching a wildcard subscription are subjected to per-topic OnAuthorize checks:
// authorized retained messages are replayed while unauthorized retained messages are suppressed.
func TestIssue2_RetainedMessageReplay_Authorization(t *testing.T) {
	gnetAddr, dialAddr := allocFreeTCPAddr(t)
	b, err := core.NewBroker(
		core.WithTCP(gnetAddr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
		core.WithHook(&retainedReplayACLHook{}),
	)
	if err != nil {
		t.Fatalf("Failed to initialize broker: %v", err)
	}

	startBrokerAndWait(t, b, dialAddr)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = b.Stop(ctx)
	}()

	// 1. devB connects and publishes a QoS 1 retained message to "devices/devB/state"
	connB, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("devB dial failed: %v", err)
	}
	defer connB.Close()

	sendConnect(t, connB, "devB", protocol.V311)
	readConnack(t, connB, protocol.V311)

	sendPacket(t, connB, &protocol.PublishPacket{
		PacketID: 1,
		Topic:    "devices/devB/state",
		Payload:  []byte(`{"secret_state":"confidential"}`),
		QoS:      1,
		Retain:   true,
	})
	readPuback(t, connB, protocol.V311)

	// 2. devA connects and publishes an authorized QoS 1 retained message to "devices/devA/state"
	connA, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("devA dial failed: %v", err)
	}
	defer connA.Close()

	sendConnect(t, connA, "devA", protocol.V311)
	readConnack(t, connA, protocol.V311)

	sendPacket(t, connA, &protocol.PublishPacket{
		PacketID: 2,
		Topic:    "devices/devA/state",
		Payload:  []byte(`{"public_state":"ok"}`),
		QoS:      1,
		Retain:   true,
	})
	readPuback(t, connA, protocol.V311)

	// 3. devA subscribes to wildcard "devices/+/state" which matches BOTH retained topics.
	// OnAuthorize allows "devices/+/state" at SUBSCRIBE, allows replay of "devices/devA/state",
	// and DENIES replay of "devices/devB/state".
	sendPacket(t, connA, &protocol.SubscribePacket{
		PacketID: 3,
		Topics:   []protocol.TopicSub{{Topic: "devices/+/state", QoS: 0}},
	})
	suback := readSuback(t, connA, protocol.V311)
	if len(suback.ReturnCodes) != 1 || suback.ReturnCodes[0] != 0x00 {
		t.Fatalf("Expected SUBACK 0x00 for wildcard subscription, got %v", suback.ReturnCodes)
	}

	// devA MUST receive its own authorized retained message...
	rx := readPublish(t, connA, protocol.V311)
	if rx.Topic != "devices/devA/state" || string(rx.Payload) != `{"public_state":"ok"}` {
		t.Fatalf("Expected allowed retained message for devA, got topic=%q payload=%q", rx.Topic, string(rx.Payload))
	}

	// ...and MUST NOT receive devB's unauthorized retained message!
	assertNoData(t, connA, 200*time.Millisecond)
}

// TestIssue3_StoreError_Propagation verifies Issue 3:
// WithPebbleStore and WithBadgerStore surface filesystem errors instead of silently swallowing them.
func TestIssue3_StoreError_Propagation(t *testing.T) {
	tmpFile, err := os.CreateTemp("", "airmq-store-file-*.tmp")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	tmpFilePath := tmpFile.Name()
	tmpFile.Close()
	defer os.Remove(tmpFilePath)

	_, err = core.NewBroker(
		core.WithTCP(":0"),
		core.WithPebbleStore(tmpFilePath),
	)
	if err == nil {
		t.Fatal("Expected NewBroker with invalid PebbleStore path to return an error, got nil")
	}
	if !strings.Contains(err.Error(), "pebble store") {
		t.Fatalf("Expected error message mentioning pebble store, got: %v", err)
	}

	_, err = core.NewBroker(
		core.WithTCP(":0"),
		core.WithBadgerStore(tmpFilePath),
	)
	if err == nil {
		t.Fatal("Expected NewBroker with invalid BadgerStore path to return an error, got nil")
	}
	if !strings.Contains(err.Error(), "badger store") {
		t.Fatalf("Expected error message mentioning badger store, got: %v", err)
	}
}

// TestIssue4_ConnectOnlyHook_PublishBypass verifies Issue 4:
// Registering a connect-only hook does not activate publish hooks (HasPublishHooks remains false).
func TestIssue4_ConnectOnlyHook_PublishBypass(t *testing.T) {
	type connectHook struct {
		core.BaseHook
		connected atomic.Bool
	}

	ch := &connectHook{}
	gnetAddr, dialAddr := allocFreeTCPAddr(t)
	b, err := core.NewBroker(
		core.WithTCP(gnetAddr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
		core.WithHook(ch),
	)
	if err != nil {
		t.Fatalf("Failed to initialize broker: %v", err)
	}

	if b.Server().HookManager().HasPublishHooks() {
		t.Fatal("Expected HasPublishHooks() to be false when only a connect hook is registered")
	}
	if b.Server().HookManager().HasAuthorizeHooks() {
		t.Fatal("Expected HasAuthorizeHooks() to be false when only a connect hook is registered")
	}

	startBrokerAndWait(t, b, dialAddr)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = b.Stop(ctx)
	}()

	conn, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	sendConnect(t, conn, "client-test", protocol.V311)
	readConnack(t, conn, protocol.V311)
}

// TestPebbleStore_BrokerPersistence_AcrossRestart verifies data persistence across server restarts.
func TestPebbleStore_BrokerPersistence_AcrossRestart(t *testing.T) {
	tempDir := t.TempDir()
	pebbleDir := filepath.Join(tempDir, "pebble_data")

	// Phase 1: Start Broker 1 with PebbleStore, publish a QoS 1 retained message
	gnetAddr1, dialAddr1 := allocFreeTCPAddr(t)
	b1, err := core.NewBroker(
		core.WithTCP(gnetAddr1),
		core.WithPebbleStore(pebbleDir),
		core.WithMulticore(false),
	)
	if err != nil {
		t.Fatalf("Broker 1 creation failed: %v", err)
	}

	startBrokerAndWait(t, b1, dialAddr1)

	conn1, err := net.Dial("tcp", dialAddr1)
	if err != nil {
		t.Fatalf("Failed to connect to Broker 1: %v", err)
	}
	sendConnect(t, conn1, "publisher-1", protocol.V311)
	readConnack(t, conn1, protocol.V311)

	sendPacket(t, conn1, &protocol.PublishPacket{
		PacketID: 1,
		Topic:    "system/config/mode",
		Payload:  []byte("industrial-mode-active"),
		QoS:      1,
		Retain:   true,
	})
	readPuback(t, conn1, protocol.V311)
	_ = conn1.Close()

	// Gracefully stop Broker 1
	ctx1, cancel1 := context.WithTimeout(context.Background(), 2*time.Second)
	if err := b1.Stop(ctx1); err != nil {
		cancel1()
		t.Fatalf("Broker 1 stop failed: %v", err)
	}
	cancel1()

	// Phase 2: Start Broker 2 on the SAME PebbleStore directory
	gnetAddr2, dialAddr2 := allocFreeTCPAddr(t)
	b2, err := core.NewBroker(
		core.WithTCP(gnetAddr2),
		core.WithPebbleStore(pebbleDir),
		core.WithMulticore(false),
	)
	if err != nil {
		t.Fatalf("Broker 2 creation failed with persisted store: %v", err)
	}

	startBrokerAndWait(t, b2, dialAddr2)
	defer func() {
		ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel2()
		_ = b2.Stop(ctx2)
	}()

	conn2, err := net.Dial("tcp", dialAddr2)
	if err != nil {
		t.Fatalf("Failed to connect to Broker 2: %v", err)
	}
	defer conn2.Close()

	sendConnect(t, conn2, "subscriber-after-restart", protocol.V311)
	readConnack(t, conn2, protocol.V311)

	sendPacket(t, conn2, &protocol.SubscribePacket{
		PacketID: 55,
		Topics:   []protocol.TopicSub{{Topic: "system/config/+", QoS: 0}},
	})
	readSuback(t, conn2, protocol.V311)

	pubPkt := readPublish(t, conn2, protocol.V311)
	if pubPkt.Topic != "system/config/mode" || string(pubPkt.Payload) != "industrial-mode-active" {
		t.Fatalf("Persisted retained message mismatch: topic=%q payload=%q", pubPkt.Topic, string(pubPkt.Payload))
	}
}
