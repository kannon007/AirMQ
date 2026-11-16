package core

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestOptions_WithPipelineSpool_OrderIndependent(t *testing.T) {
	cfg := defaultBrokerConfig()
	WithPipelineSpool(250, 50, 2)(cfg)
	WithPipeline("mock", nil, []string{"#"}, t.TempDir())(cfg)

	if cfg.pipelineConfig == nil {
		t.Fatalf("expected pipelineConfig to be initialized")
	}
	if cfg.pipelineConfig.batchSize != 250 || cfg.pipelineConfig.flushMs != 50 || cfg.pipelineConfig.maxQuotaGB != 2 {
		t.Fatalf("expected spool tuning 250/50/2, got %d/%d/%d",
			cfg.pipelineConfig.batchSize, cfg.pipelineConfig.flushMs, cfg.pipelineConfig.maxQuotaGB)
	}
	if cfg.pipelineConfig.driver != "mock" {
		t.Fatalf("expected driver mock, got %q", cfg.pipelineConfig.driver)
	}
}

func TestOptions_WithProcessor_ChainingSameFilter(t *testing.T) {
	var order []string
	var p1Count, p2Count atomic.Int32

	b, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithProcessor("sensors/#", "step1", NewFuncProcessor(nil, func(c *Context) error {
			p1Count.Add(1)
			order = append(order, "step1")
			c.Message.Payload = append(c.Message.Payload, []byte("-p1")...)
			return nil
		})),
		WithProcessor("sensors/#", "step2", NewFuncProcessor(nil, func(c *Context) error {
			p2Count.Add(1)
			order = append(order, "step2")
			c.Message.Payload = append(c.Message.Payload, []byte("-p2")...)
			return nil
		})),
	)
	if err != nil {
		t.Fatalf("NewBroker failed: %v", err)
	}
	defer func() { _ = b.Stop(context.Background()) }()

	var received string
	_, err = b.Subscribe("sensors/#", 0, func(_ string, payload []byte) {
		received = string(payload)
	})
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	if err := b.Publish("sensors/temp", []byte("init"), 0, false); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	if p1Count.Load() != 1 || p2Count.Load() != 1 {
		t.Fatalf("expected both chained processors to run once, got p1=%d p2=%d", p1Count.Load(), p2Count.Load())
	}
	if len(order) != 2 || order[0] != "step1" || order[1] != "step2" {
		t.Fatalf("unexpected processor execution order: %v", order)
	}
	if received != "init-p1-p2" {
		t.Fatalf("expected chained payload 'init-p1-p2', got %q", received)
	}
}

func TestOptions_WithClusterSecret(t *testing.T) {
	b, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithCluster("node-secret-test", "127.0.0.1:0", nil),
		WithClusterSecret("super-secret-hmac-key"),
	)
	if err != nil {
		t.Fatalf("NewBroker with cluster secret failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = b.Stop(ctx)
}
