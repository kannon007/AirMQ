package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/kannon007/AirMQ/core"
)

// CustomAuthHook implements core.Hook for custom client authentication (OnConnect)
// and fine-grained topic ACL authorization (OnAuthorize).
type CustomAuthHook struct {
	core.BaseHook
}

func (h *CustomAuthHook) Name() string {
	return "CustomAuthHook"
}

// OnConnect triggers on client CONNECT handshake.
func (h *CustomAuthHook) OnConnect(ctx *core.ClientContext, pkt *core.ConnectPacket) (bool, byte, error) {
	log.Printf("[Auth] CONNECT: ClientID=%s, Username=%s, RemoteAddr=%s",
		pkt.ClientID, pkt.Username, ctx.RemoteAddr)

	if pkt.ClientID == "" {
		return false, 0x85, fmt.Errorf("client identifier not valid")
	}

	if pkt.Username == "admin" {
		if string(pkt.Password) != "secret_admin_pass" {
			return false, 0x86, fmt.Errorf("bad user name or password")
		}
		return true, 0x00, nil
	}

	if strings.HasPrefix(pkt.Username, "dev_") && string(pkt.Password) == "device_token_2026" {
		return true, 0x00, nil
	}

	return false, 0x86, fmt.Errorf("bad user name or password")
}

// OnAuthorize enforces topic-level ACL rules on PUBLISH and SUBSCRIBE.
func (h *CustomAuthHook) OnAuthorize(ctx *core.ClientContext, action core.AuthAction, topic string) (bool, error) {
	if ctx.Username == "admin" {
		return true, nil
	}

	expectedPrefix := fmt.Sprintf("devices/%s/", ctx.ClientID)
	switch action {
	case core.AuthActionPublish:
		if strings.HasPrefix(topic, expectedPrefix) {
			return true, nil
		}
		log.Printf("[ACL] Denied PUBLISH: Client=%s Topic=%s", ctx.ClientID, topic)
		return false, fmt.Errorf("permission denied for publish on topic %s", topic)

	case core.AuthActionSubscribe:
		if strings.HasPrefix(topic, expectedPrefix) || topic == "broadcast/#" {
			return true, nil
		}
		log.Printf("[ACL] Denied SUBSCRIBE: Client=%s Topic=%s", ctx.ClientID, topic)
		return false, fmt.Errorf("permission denied for subscribe on topic %s", topic)
	}

	return false, nil
}

func main() {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("Failed to allocate free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	broker, err := core.NewBroker(
		core.WithTCP(addr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
		core.WithHook(&CustomAuthHook{}),
	)
	if err != nil {
		log.Fatalf("Failed to initialize broker: %v", err)
	}

	var deliveredCount atomic.Int32
	unsub, err := broker.Subscribe("devices/+/telemetry", 0, func(topic string, payload []byte) {
		deliveredCount.Add(1)
		log.Printf("[In-Process Sub] Delivered: topic=%s payload=%s", topic, string(payload))
	})
	if err != nil {
		log.Fatalf("In-process subscribe failed: %v", err)
	}
	defer unsub()

	go func() {
		log.Printf("MQTT Broker (CustomAuthHook) listening on %s ...", addr)
		_ = broker.Start()
	}()
	waitForTCP(addr)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = broker.Stop(ctx)
	}()

	// 1. Valid device connection
	log.Println("\n--- Case 1: Valid device credentials ---")
	conn1, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		log.Fatalf("Dial failed: %v", err)
	}
	if err := sendConnect(conn1, "device-001", "dev_sensor_01", "device_token_2026"); err != nil {
		log.Fatalf("Send CONNECT failed: %v", err)
	}
	ack1, err := readConnack(conn1)
	if err != nil {
		log.Fatalf("Read CONNACK failed: %v", err)
	}
	log.Printf(">>> Client 1 CONNACK code = 0x%02X (expected 0x00)", ack1)

	// 2. Wrong password rejected
	log.Println("\n--- Case 2: Invalid password rejected ---")
	conn2, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		log.Fatalf("Dial failed: %v", err)
	}
	_ = sendConnect(conn2, "device-002", "dev_sensor_02", "WRONG_PASSWORD_HACK")
	ack2, err := readConnack(conn2)
	log.Printf(">>> Client 2 CONNACK code = 0x%02X (err=%v, expected 0x04/0x86 rejection)", ack2, err)
	_ = conn2.Close()

	// 3. Admin connection
	log.Println("\n--- Case 3: Admin credentials ---")
	conn3, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		log.Fatalf("Dial failed: %v", err)
	}
	_ = sendConnect(conn3, "admin-console", "admin", "secret_admin_pass")
	ack3, err := readConnack(conn3)
	if err != nil {
		log.Fatalf("Read admin CONNACK failed: %v", err)
	}
	log.Printf(">>> Client 3 CONNACK code = 0x%02X (expected 0x00)", ack3)
	_ = conn3.Close()

	// 4. Exercise OnAuthorize for SUBSCRIBE (allowed vs denied)
	log.Println("\n--- Case 4: OnAuthorize SUBSCRIBE ACL ---")
	if err := sendSubscribe(conn1, 1, "devices/device-002/#", 0); err != nil {
		log.Fatalf("Send unauthorized SUBSCRIBE failed: %v", err)
	}
	subCodeDenied, err := readSubackCode(conn1)
	if err != nil {
		log.Fatalf("Read SUBACK failed: %v", err)
	}
	log.Printf(">>> SUBSCRIBE devices/device-002/# -> SUBACK code = 0x%02X (expected 0x80 denied)", subCodeDenied)

	if err := sendSubscribe(conn1, 2, "devices/device-001/#", 0); err != nil {
		log.Fatalf("Send authorized SUBSCRIBE failed: %v", err)
	}
	subCodeAllowed, err := readSubackCode(conn1)
	if err != nil {
		log.Fatalf("Read SUBACK failed: %v", err)
	}
	log.Printf(">>> SUBSCRIBE devices/device-001/# -> SUBACK code = 0x%02X (expected 0x00 allowed)", subCodeAllowed)

	// 5. Exercise OnAuthorize for PUBLISH (denied vs allowed)
	log.Println("\n--- Case 5: OnAuthorize PUBLISH ACL ---")
	if err := sendPublishQoS0(conn1, "devices/device-002/telemetry", `{"temp":99.9}`); err != nil {
		log.Fatalf("Send unauthorized PUBLISH failed: %v", err)
	}
	if err := sendPublishQoS0(conn1, "devices/device-001/telemetry", `{"temp":24.5}`); err != nil {
		log.Fatalf("Send authorized PUBLISH failed: %v", err)
	}
	// Drain loopback echo to device-001
	_, _, _ = readPacket(conn1)
	_ = conn1.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && deliveredCount.Load() == 0 {
		time.Sleep(15 * time.Millisecond)
	}
	log.Printf(">>> Delivered authorized telemetry count = %d (expected 1; unauthorized publish was blocked)", deliveredCount.Load())
}

func waitForTCP(addr string) {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	log.Fatalf("Timed out waiting for broker at %s", addr)
}

func appendRemainingLength(dst []byte, length int) []byte {
	for {
		encodedByte := byte(length % 128)
		length /= 128
		if length > 0 {
			encodedByte |= 0x80
		}
		dst = append(dst, encodedByte)
		if length == 0 {
			break
		}
	}
	return dst
}

func buildMQTTFrame(header byte, body []byte) []byte {
	frame := make([]byte, 0, 1+4+len(body))
	frame = append(frame, header)
	frame = appendRemainingLength(frame, len(body))
	frame = append(frame, body...)
	return frame
}

func appendMQTTString(dst []byte, s string) []byte {
	dst = append(dst, byte(len(s)>>8), byte(len(s)))
	return append(dst, s...)
}

func sendConnect(c net.Conn, clientID, user, pass string) error {
	var body []byte
	body = append(body, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04)
	flags := byte(0x02) // CleanSession
	if user != "" {
		flags |= 0x80
	}
	if pass != "" {
		flags |= 0x40
	}
	body = append(body, flags, 0x00, 0x3C)
	body = appendMQTTString(body, clientID)
	if user != "" {
		body = appendMQTTString(body, user)
	}
	if pass != "" {
		body = appendMQTTString(body, pass)
	}

	_, err := c.Write(buildMQTTFrame(0x10, body))
	return err
}

func sendSubscribe(c net.Conn, packetID uint16, filter string, qos byte) error {
	var body []byte
	body = append(body, byte(packetID>>8), byte(packetID))
	body = appendMQTTString(body, filter)
	body = append(body, qos)
	_, err := c.Write(buildMQTTFrame(0x82, body))
	return err
}

func sendPublishQoS0(c net.Conn, topic, payload string) error {
	var body []byte
	body = appendMQTTString(body, topic)
	body = append(body, payload...)
	_, err := c.Write(buildMQTTFrame(0x30, body))
	return err
}

func readPacket(c net.Conn) (byte, []byte, error) {
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	var hdr [1]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		return 0, nil, err
	}
	remLen := 0
	mult := 1
	for i := 0; i < 4; i++ {
		var b [1]byte
		if _, err := io.ReadFull(c, b[:]); err != nil {
			return 0, nil, err
		}
		remLen += int(b[0]&0x7F) * mult
		mult *= 128
		if b[0]&0x80 == 0 {
			break
		}
	}
	body := make([]byte, remLen)
	if remLen > 0 {
		if _, err := io.ReadFull(c, body); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], body, nil
}

func readConnack(c net.Conn) (byte, error) {
	hdr, body, err := readPacket(c)
	if err != nil {
		return 0xFF, err
	}
	if hdr != 0x20 || len(body) < 2 {
		return 0xFF, fmt.Errorf("unexpected packet 0x%02X len=%d", hdr, len(body))
	}
	return body[1], nil
}

func readSubackCode(c net.Conn) (byte, error) {
	hdr, body, err := readPacket(c)
	if err != nil {
		return 0xFF, err
	}
	if hdr != 0x90 || len(body) < 3 {
		return 0xFF, fmt.Errorf("unexpected packet 0x%02X len=%d", hdr, len(body))
	}
	return body[2], nil
}
