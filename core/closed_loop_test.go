package core_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/core"
	"github.com/kannon007/AirMQ/pkg/protocol"
)

// ==============================================================================
// 物联网端到端全链路双向业务闭环自动化测试 (Downlink Command & Uplink ACK Closed Loop)
// ==============================================================================

// TestBidirectional_Command_And_Ack_ClosedLoop verifies:
// Cloud command -> Downlink Pipeline validation -> Edge device execution -> Uplink ACK -> Uplink Pipeline confirmation.
func TestBidirectional_Command_And_Ack_ClosedLoop(t *testing.T) {
	gnetAddr, dialAddr := allocFreeTCPAddr(t)
	b, err := core.NewBroker(
		core.WithTCP(gnetAddr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
	)
	if err != nil {
		t.Fatalf("Failed to initialize broker: %v", err)
	}

	downlinkPipe := core.NewPipe()
	var downlinkChecked atomic.Int64
	downlinkPipe.Add("downlink_validator", core.NewFuncProcessor(
		func(c *core.Context) bool {
			return c.Message != nil
		},
		func(c *core.Context) error {
			downlinkChecked.Add(1)
			var cmd struct {
				ReqID  string `json:"req_id"`
				Action string `json:"action"`
			}
			if err := json.Unmarshal(c.Message.Payload, &cmd); err != nil || cmd.ReqID == "" {
				c.Drop("malformed downlink command")
				return nil
			}
			return nil
		},
	))
	b.Handle("devices/+/cmd", downlinkPipe)

	uplinkPipe := core.NewPipe()
	var uplinkAckConfirmed atomic.Int64
	uplinkPipe.Add("ack_processor", core.NewFuncProcessor(
		func(c *core.Context) bool {
			return c.Message != nil
		},
		func(c *core.Context) error {
			uplinkAckConfirmed.Add(1)
			return nil
		},
	))
	b.Handle("devices/+/ack", uplinkPipe)

	startBrokerAndWait(t, b, dialAddr)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = b.Stop(ctx)
	}()

	conn, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("Device failed to connect to broker: %v", err)
	}
	defer conn.Close()

	sendConnect(t, conn, "pump_substation_01", protocol.V311)
	readConnack(t, conn, protocol.V311)

	cmdTopic := "devices/pump_substation_01/cmd"
	sendPacket(t, conn, &protocol.SubscribePacket{
		PacketID: 1,
		Topics:   []protocol.TopicSub{{Topic: cmdTopic, QoS: protocol.QoS0}},
	})
	readSuback(t, conn, protocol.V311)

	ackReceivedCh := make(chan string, 1)
	unsubAck, err := b.Subscribe("devices/+/ack", 0, func(topic string, payload []byte) {
		ackReceivedCh <- string(payload)
	})
	if err != nil {
		t.Fatalf("Cloud failed to subscribe ack: %v", err)
	}
	defer unsubAck()

	reqPayload := `{"req_id":"req_speed_888","action":"adjust_frequency","hz":50.5}`
	startTime := time.Now()
	if err := b.Publish(cmdTopic, []byte(reqPayload), 0, false); err != nil {
		t.Fatalf("Cloud downlink dispatch failed: %v", err)
	}

	pubPkt := readPublish(t, conn, protocol.V311)
	if pubPkt.Topic != cmdTopic {
		t.Fatalf("Device received unexpected topic: %q", pubPkt.Topic)
	}

	var receivedCmd struct {
		ReqID  string  `json:"req_id"`
		Action string  `json:"action"`
		Hz     float64 `json:"hz"`
	}
	if err := json.Unmarshal(pubPkt.Payload, &receivedCmd); err != nil {
		t.Fatalf("Failed to parse downlink payload: %v", err)
	}
	if receivedCmd.ReqID != "req_speed_888" || receivedCmd.Hz != 50.5 {
		t.Fatalf("Device payload mismatch: got %+v", receivedCmd)
	}

	ackTopic := "devices/pump_substation_01/ack"
	ackPayload := fmt.Sprintf(`{"req_id":"%s","status":"SUCCESS","applied_hz":%.1f}`, receivedCmd.ReqID, receivedCmd.Hz)
	sendPacket(t, conn, &protocol.PublishPacket{
		ProtocolLevel: protocol.V311,
		Topic:         ackTopic,
		Payload:       []byte(ackPayload),
		QoS:           protocol.QoS0,
	})

	select {
	case ackStr := <-ackReceivedCh:
		elapsed := time.Since(startTime)
		t.Logf(">>> Round-Trip Latency: %v", elapsed)
		var ack struct {
			ReqID     string  `json:"req_id"`
			Status    string  `json:"status"`
			AppliedHz float64 `json:"applied_hz"`
		}
		if err := json.Unmarshal([]byte(ackStr), &ack); err != nil {
			t.Fatalf("Failed to parse ack: %v", err)
		}
		if ack.ReqID != "req_speed_888" || ack.Status != "SUCCESS" || ack.AppliedHz != 50.5 {
			t.Fatalf("ACK payload mismatch: got %+v", ack)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Timeout waiting for device ACK to reach cloud (Closed Loop Broken!)")
	}

	if downlinkChecked.Load() != 1 {
		t.Errorf("Expected downlinkChecked=1, got %d", downlinkChecked.Load())
	}
	if uplinkAckConfirmed.Load() != 1 {
		t.Errorf("Expected uplinkAckConfirmed=1, got %d", uplinkAckConfirmed.Load())
	}
}

// TestBidirectional_MQTT5_RequestResponse_ClosedLoop verifies genuine MQTT 5.0 Request-Response
// RPC over wire packets carrying ResponseTopic and CorrelationData properties end-to-end.
func TestBidirectional_MQTT5_RequestResponse_ClosedLoop(t *testing.T) {
	gnetAddr, dialAddr := allocFreeTCPAddr(t)
	b, err := core.NewBroker(
		core.WithTCP(gnetAddr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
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

	// 1. RPC Provider connects using MQTT 5.0 and subscribes to "rpc/calculator"
	providerConn, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("Provider failed to connect: %v", err)
	}
	defer providerConn.Close()

	sendConnect(t, providerConn, "rpc_provider_node", protocol.V50)
	readConnack(t, providerConn, protocol.V50)

	sendPacket(t, providerConn, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "rpc/calculator", QoS: protocol.QoS0}},
	})
	readSuback(t, providerConn, protocol.V50)

	// 2. RPC Caller connects using MQTT 5.0 and subscribes to its callback ResponseTopic
	responseTopic := "rpc/client_callback/uuid123"
	correlationData := []byte("corr-req-98765")

	callerConn, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("Caller failed to connect: %v", err)
	}
	defer callerConn.Close()

	sendConnect(t, callerConn, "rpc_caller_node", protocol.V50)
	readConnack(t, callerConn, protocol.V50)

	sendPacket(t, callerConn, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      2,
		Topics:        []protocol.TopicSub{{Topic: responseTopic, QoS: protocol.QoS0}},
	})
	readSuback(t, callerConn, protocol.V50)

	// 3. Caller publishes an MQTT 5.0 request carrying ResponseTopic & CorrelationData over the wire
	reqPkt := &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "rpc/calculator",
		Payload:       []byte(`{"op":"multiply","x":21,"y":2}`),
		QoS:           protocol.QoS0,
		Properties: &protocol.Properties{
			ResponseTopic:   responseTopic,
			CorrelationData: correlationData,
		},
	}
	sendPacket(t, callerConn, reqPkt)

	// 4. Provider receives the MQTT 5.0 request and verifies ResponseTopic & CorrelationData properties
	rxReq := readPublish(t, providerConn, protocol.V50)
	if rxReq.Properties == nil {
		t.Fatalf("Expected MQTT 5.0 Properties on forwarded request, got nil")
	}
	if rxReq.Properties.ResponseTopic != responseTopic {
		t.Fatalf("Expected ResponseTopic %q, got %q", responseTopic, rxReq.Properties.ResponseTopic)
	}
	if !bytes.Equal(rxReq.Properties.CorrelationData, correlationData) {
		t.Fatalf("Expected CorrelationData %q, got %q", correlationData, rxReq.Properties.CorrelationData)
	}

	var reqData struct {
		Op string `json:"op"`
		X  int    `json:"x"`
		Y  int    `json:"y"`
	}
	if err := json.Unmarshal(rxReq.Payload, &reqData); err != nil {
		t.Fatalf("json unmarshal error: %v", err)
	}
	result := reqData.X * reqData.Y // 21 * 2 = 42

	// 5. Provider sends reply to rxReq.Properties.ResponseTopic echoing CorrelationData
	replyPkt := &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         rxReq.Properties.ResponseTopic,
		Payload:       []byte(fmt.Sprintf(`{"result":%d}`, result)),
		QoS:           protocol.QoS0,
		Properties: &protocol.Properties{
			CorrelationData: rxReq.Properties.CorrelationData,
		},
	}
	sendPacket(t, providerConn, replyPkt)

	// 6. Caller receives the MQTT 5.0 reply and verifies CorrelationData + computed result
	rxReply := readPublish(t, callerConn, protocol.V50)
	if rxReply.Topic != responseTopic {
		t.Fatalf("Expected reply topic %q, got %q", responseTopic, rxReply.Topic)
	}
	if rxReply.Properties == nil || !bytes.Equal(rxReply.Properties.CorrelationData, correlationData) {
		t.Fatalf("Expected echoed CorrelationData %q on reply, got %+v", correlationData, rxReply.Properties)
	}

	var reply struct {
		Result int `json:"result"`
	}
	if err := json.Unmarshal(rxReply.Payload, &reply); err != nil {
		t.Fatalf("Failed to unmarshal reply payload: %v", err)
	}
	if reply.Result != 42 {
		t.Fatalf("Expected RPC result 42, got %d", reply.Result)
	}
	t.Logf(">>> MQTT 5.0 RPC closed-loop succeeded with ResponseTopic=%s CorrelationData=%q result=%d",
		rxReq.Properties.ResponseTopic, rxReply.Properties.CorrelationData, reply.Result)
}

// TestBidirectional_Downlink_QoS1_Handshake_ClosedLoop verifies QoS 1 downlink PUBACK handshake.
func TestBidirectional_Downlink_QoS1_Handshake_ClosedLoop(t *testing.T) {
	gnetAddr, dialAddr := allocFreeTCPAddr(t)
	b, err := core.NewBroker(
		core.WithTCP(gnetAddr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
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

	conn, err := net.Dial("tcp", dialAddr)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	sendConnect(t, conn, "reliable_valve_01", protocol.V311)
	readConnack(t, conn, protocol.V311)

	sendPacket(t, conn, &protocol.SubscribePacket{
		PacketID: 10,
		Topics:   []protocol.TopicSub{{Topic: "valves/01/control", QoS: protocol.QoS1}},
	})
	readSuback(t, conn, protocol.V311)

	if err := b.Publish("valves/01/control", []byte("SHUTDOWN_EMERGENCY"), protocol.QoS1, false); err != nil {
		t.Fatalf("QoS 1 downlink publish failed: %v", err)
	}

	pubPkt := readPublish(t, conn, protocol.V311)
	if pubPkt.QoS != protocol.QoS1 {
		t.Fatalf("Expected QoS 1 packet, got QoS %d", pubPkt.QoS)
	}

	sendPacket(t, conn, &protocol.PubackPacket{
		PacketID: pubPkt.PacketID,
	})

	t.Logf(">>> QoS 1 downlink PUBACK handshake verified (PacketID: %d)", pubPkt.PacketID)
}
