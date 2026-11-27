package core_test

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/core"
	"github.com/kannon007/AirMQ/pkg/protocol"
)

func TestCoreBroker_Pipeline_AuthAndValidation(t *testing.T) {
	gnetAddr, dialAddr := allocFreeTCPAddr(t)

	// 1. Compose an idiomatic Go Pipe with self-contained Processors
	pipe := core.NewPipe()
	pipe.Add("auth_guard", core.NewAuthProcessor(func(clientID, username string) bool {
		return clientID == "trusted_sensor" || clientID == "$internal"
	}))
	pipe.Add("json_validator", core.NewValidateProcessor(
		core.NewJSONValidator("syntax_check"),
	))
	pipe.Add("enricher", core.NewTransformProcessor(func(msg *core.Message) error {
		enriched := fmt.Sprintf(`{"raw":%s,"gateway":"edge_01"}`, string(msg.Payload))
		msg.SetPayload([]byte(enriched))
		return nil
	}))

	// 2. Initialize standalone Broker with the pipeline bound to "telemetry/#"
	b, err := core.NewBroker(
		core.WithTCP(gnetAddr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
		core.WithPipe("telemetry/#", pipe),
	)
	if err != nil {
		t.Fatalf("Failed to create broker: %v", err)
	}

	startBrokerAndWait(t, b, dialAddr)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = b.Stop(ctx)
	}()

	var receivedCount atomic.Int32
	var lastPayload atomic.Pointer[string]

	unsub, err := b.Subscribe("telemetry/#", 0, func(topic string, payload []byte) {
		str := string(payload)
		lastPayload.Store(&str)
		receivedCount.Add(1)
	})
	if err != nil {
		t.Fatalf("Subscribe error: %v", err)
	}
	defer unsub()

	// Case A: Unauthorized Client -> Must be rejected by AuthProcessor
	conn, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("Failed to dial: %v", err)
	}
	sendConnect(t, conn, "unauthorized_attacker", protocol.V311)
	readConnack(t, conn, protocol.V311)

	sendPacket(t, conn, &protocol.PublishPacket{
		Topic:   "telemetry/sensor1",
		Payload: []byte(`{"val":10}`),
		QoS:     0,
	})
	_ = conn.Close()

	// Case B: Authorized Client but INVALID JSON -> Must be dropped by ValidateProcessor
	conn2, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("Failed to redial: %v", err)
	}
	defer conn2.Close()

	sendConnect(t, conn2, "trusted_sensor", protocol.V311)
	readConnack(t, conn2, protocol.V311)

	sendPacket(t, conn2, &protocol.PublishPacket{
		Topic:   "telemetry/sensor1",
		Payload: []byte(`NOT_JSON_DATA`),
		QoS:     0,
	})

	// Case C: Authorized Client and VALID JSON -> Must be enriched and delivered
	sendPacket(t, conn2, &protocol.PublishPacket{
		Topic:   "telemetry/sensor1",
		Payload: []byte(`{"val":42}`),
		QoS:     0,
	})

	waitUntil(t, 2*time.Second, "valid enriched telemetry message delivered", func() bool {
		return receivedCount.Load() == 1
	})

	expected := `{"raw":{"val":42},"gateway":"edge_01"}`
	if lastPayload.Load() == nil || *lastPayload.Load() != expected {
		t.Errorf("Unexpected delivered payload: got %v, want %s", lastPayload.Load(), expected)
	}

	stats := pipe.Stats()
	if len(stats) != 3 {
		t.Fatalf("Expected 3 processor stats, got %d", len(stats))
	}
}

func TestCoreBroker_Pipeline_DynamicAddAndRemove(t *testing.T) {
	gnetAddr, dialAddr := allocFreeTCPAddr(t)

	b, err := core.NewBroker(
		core.WithTCP(gnetAddr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
	)
	if err != nil {
		t.Fatalf("Failed to create broker: %v", err)
	}

	startBrokerAndWait(t, b, dialAddr)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = b.Stop(ctx)
	}()

	var deliveredCount atomic.Int32
	unsub, err := b.Subscribe("devices/#", 0, func(topic string, payload []byte) {
		deliveredCount.Add(1)
	})
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	defer unsub()

	// 1. Initial publish passes through (no pipeline registered)
	if err := b.Publish("devices/machine1", []byte("ok"), 0, false); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	waitUntil(t, 2*time.Second, "initial publish delivered", func() bool {
		return deliveredCount.Load() == 1
	})

	// 2. Dynamically attach processor via b.AddProcessorFunc
	b.AddProcessorFunc("devices/#", "security_guard",
		func(c *core.Context) bool {
			return c.Message != nil && string(c.Message.Payload) == "blocked_payload"
		},
		func(c *core.Context) error {
			c.Drop("blocked")
			return nil
		},
	)

	// 3. Publish blocked payload -> should be dropped immediately
	_ = b.Publish("devices/machine1", []byte("blocked_payload"), 0, false)
	if deliveredCount.Load() != 1 {
		t.Fatalf("Expected count to remain 1 (blocked_payload should be dropped), got %d", deliveredCount.Load())
	}

	// 4. Dynamically remove pipeline
	if !b.RemovePipeline("devices/#") {
		t.Fatal("Expected RemovePipeline to return true")
	}

	// 5. Publish again -> now it passes through
	if err := b.Publish("devices/machine1", []byte("blocked_payload"), 0, false); err != nil {
		t.Fatalf("Publish after remove failed: %v", err)
	}
	waitUntil(t, 2*time.Second, "post-remove publish delivered", func() bool {
		return deliveredCount.Load() == 2
	})
}

func TestCoreBroker_WithProcessorOption(t *testing.T) {
	gnetAddr, dialAddr := allocFreeTCPAddr(t)

	var processedCount atomic.Int32

	b, err := core.NewBroker(
		core.WithTCP(gnetAddr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
		core.WithProcessor("metrics/#", "metric_counter",
			core.NewFuncProcessor(
				func(c *core.Context) bool { return true },
				func(c *core.Context) error {
					processedCount.Add(1)
					return nil
				},
			),
		),
	)
	if err != nil {
		t.Fatalf("Failed to create broker: %v", err)
	}

	startBrokerAndWait(t, b, dialAddr)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = b.Stop(ctx)
	}()

	if err := b.Publish("metrics/cpu", []byte("80%"), 0, false); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	waitUntil(t, 2*time.Second, "processor processed 1 message", func() bool {
		return processedCount.Load() == 1
	})
}
