package pipeline

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestRedpandaSink_RegistrationAndInit(t *testing.T) {
	sink, err := CreateSink("redpanda")
	if err != nil {
		t.Fatalf("expected redpanda sink to be registered, got error: %v", err)
	}
	defer sink.Close()

	if sink.Name() != "redpanda" {
		t.Errorf("expected sink name 'redpanda', got %s", sink.Name())
	}

	cfg := map[string]any{
		"brokers": []string{"127.0.0.1:9092"},
		"topic":   "iot.redpanda",
	}

	if err := sink.Init(context.Background(), cfg); err != nil {
		t.Fatalf("failed to init redpanda sink: %v", err)
	}

	rpSink, ok := sink.(*RedpandaSink)
	if !ok {
		t.Fatalf("expected *RedpandaSink type")
	}

	brokers := rpSink.GetBrokers()
	if len(brokers) != 1 || brokers[0] != "127.0.0.1:9092" {
		t.Errorf("unexpected brokers: %v", brokers)
	}
}

func TestRedpandaSink_WirePingAndRejection(t *testing.T) {
	// 1. Real Kafka/Redpanda wire server succeeds
	srv := startMockKafkaServer(t, 2)
	defer srv.Close()

	sink := NewRedpandaSink()
	defer sink.Close()
	_ = sink.Init(context.Background(), map[string]any{
		"brokers": []string{srv.addr},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := sink.Ping(ctx); err != nil {
		t.Errorf("expected Ping to succeed against mock Redpanda server, got: %v", err)
	}
	if err := sink.HealthCheck(ctx); err != nil {
		t.Errorf("expected HealthCheck to succeed, got: %v", err)
	}

	// 2. Raw TCP listener that closes without Metadata response must fail Ping
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer rawLn.Close()
	go func() {
		for {
			c, err := rawLn.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	sink.UpdateBrokers([]string{rawLn.Addr().String()})
	if err := sink.Ping(ctx); err == nil {
		t.Errorf("expected Ping to reject raw TCP close without Kafka Metadata response")
	}
}

func TestRedpandaSink_SendBatch(t *testing.T) {
	srv := startMockKafkaServer(t, 1)
	defer srv.Close()

	sink := NewRedpandaSink()
	defer sink.Close()
	_ = sink.Init(context.Background(), map[string]any{
		"brokers": []string{srv.addr},
		"topic":   "redpanda.default",
	})

	rec := AcquireRecord()
	rec.ID = 202
	rec.Topic = "sensors/telemetry"
	rec.Target = "redpanda.events"
	rec.Value = []byte("hello redpanda")

	failed, err := sink.SendBatch(context.Background(), []*Record{rec})
	if err != nil {
		t.Errorf("expected SendBatch to succeed against mock Redpanda server, got: %v", err)
	}
	if len(failed) != 0 {
		t.Errorf("expected 0 failed records, got %d", len(failed))
	}
	ReleaseRecord(rec)

	msgs := srv.Messages()
	if len(msgs) != 1 || msgs[0].Topic != "redpanda.events" || string(msgs[0].Value) != "hello redpanda" {
		t.Fatalf("unexpected produced messages: %+v", msgs)
	}
}
