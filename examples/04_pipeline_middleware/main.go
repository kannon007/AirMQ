package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	"github.com/kannon007/AirMQ/core"
)

// DeviceHealthMonitorProcessor is a self-contained custom processor implementing Match and Process.
type DeviceHealthMonitorProcessor struct {
	alertThreshold float64
}

// Match checks whether the context contains a device health payload.
func (p *DeviceHealthMonitorProcessor) Match(c *core.Context) bool {
	return c != nil && c.Message != nil &&
		strings.HasPrefix(c.Message.Topic, "devices/") &&
		strings.Contains(string(c.Message.Payload), "health")
}

// Process logs the captured device health metric.
func (p *DeviceHealthMonitorProcessor) Process(c *core.Context) error {
	log.Printf("[HealthMonitor] Captured health metric: topic=%s, payload=%s", c.Message.Topic, string(c.Message.Payload))
	return nil
}

func main() {
	log.Println("==================================================================")
	log.Println(" [Demo 04] Unified Self-Contained Processor Pipeline Architecture   ")
	log.Println("==================================================================")

	pipe := core.NewPipe()
	pipe.
		Add("auth_guard", core.NewAuthProcessor(func(clientID, username string) bool {
			allowed := strings.HasPrefix(clientID, "edge_") || clientID == "$internal"
			if !allowed {
				log.Printf("[-] [AuthProcessor] Rejected publish: clientID=%s", clientID)
			} else {
				log.Printf("[+] [AuthProcessor] Authorized: clientID=%s", clientID)
			}
			return allowed
		})).
		Add("json_validator", core.NewValidateProcessor(
			core.NewJSONValidator("json_syntax_check"),
			core.WithValidateTopic("telemetry/#"),
			core.WithValidateOnFail(func(c *core.Context, err error) {
				log.Printf("[-] [ValidateProcessor] Invalid JSON dropped: %v", err)
				c.Drop("corrupted json payload")
			}),
		)).
		Add("data_enricher", core.NewTransformProcessor(func(msg *core.Message) error {
			enriched := fmt.Sprintf(`{"raw":%s,"gateway_ts":%d}`, string(msg.Payload), time.Now().UnixMilli())
			msg.SetPayload([]byte(enriched))
			log.Printf("[*] [TransformProcessor] Enriched payload: %s", enriched)
			return nil
		}, core.WithTransformTopic("telemetry/#"))).
		Add("kafka_sink", core.NewForwardProcessor(func(msg *core.Message) error {
			log.Printf("[>] [ForwardProcessor] Dispatched to external sink: bytes=%d", len(msg.Payload))
			return nil
		}, true, core.WithForwardTopic("telemetry/#"))).
		Add("health_monitor", &DeviceHealthMonitorProcessor{alertThreshold: 90.0})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("Failed to allocate free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	b, err := core.NewBroker(
		core.WithTCP(addr),
		core.WithMemoryStore(),
		core.WithMulticore(false),
		core.WithPipe("telemetry/#", pipe),
		core.WithPipe("devices/#", pipe),
	)
	if err != nil {
		log.Fatalf("Broker initialization failed: %v", err)
	}

	go func() {
		if err := b.Start(); err != nil {
			log.Printf("Broker exited: %v", err)
		}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c, dErr := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if dErr == nil {
			_ = c.Close()
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = b.Stop(ctx)
	}()

	unsub, err := b.Subscribe("telemetry/#", 0, func(topic string, payload []byte) {
		log.Printf(">>> [MQTT Local Subscriber] topic=%s, payload=%s", topic, string(payload))
	})
	if err != nil {
		log.Fatalf("Failed to subscribe to telemetry/#: %v", err)
	}
	defer unsub()

	log.Println("\n--- [Test 1] Publish invalid JSON (dropped at json_validator) ---")
	_ = b.Publish("telemetry/motor_01", []byte("ILLEGAL_JSON_PAYLOAD"), 0, false)
	time.Sleep(50 * time.Millisecond)

	log.Println("\n--- [Test 2] Publish valid JSON (full pipeline execution) ---")
	if err := b.Publish("telemetry/motor_01", []byte(`{"voltage":220,"current":5.2}`), 0, false); err != nil {
		log.Fatalf("Publish failed: %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	log.Println("\n--- [Test 3] Publish device health payload (matched by health_monitor) ---")
	if err := b.Publish("devices/edge_gw01", []byte(`{"health":"OK","cpu_usage":12.5}`), 0, false); err != nil {
		log.Fatalf("Publish failed: %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	log.Println("\n--- [Real-Time Processor Stats] ---")
	fmt.Println(pipe.PrintStats())
	log.Println("=== Demo 04 Complete ===")
}
