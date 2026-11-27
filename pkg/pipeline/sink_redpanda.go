package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
)

func init() {
	RegisterSink("redpanda", func() Sink { return NewRedpandaSink() })
}

// RedpandaSink delivers records to a Redpanda cluster using Kafka wire protocol compatibility.
type RedpandaSink struct {
	mu           sync.RWMutex
	brokers      []string
	defaultTopic string
	opts         kafkaWireOptions
	writer       KafkaBatchWriter
	customWriter bool
}

// NewRedpandaSink creates a new RedpandaSink.
func NewRedpandaSink() *RedpandaSink {
	return &RedpandaSink{
		brokers:      []string{"127.0.0.1:9092"},
		defaultTopic: "mqtt_telemetry",
		opts:         defaultKafkaOptions(),
	}
}

func (r *RedpandaSink) Name() string {
	return "redpanda"
}

func (r *RedpandaSink) Init(ctx context.Context, config map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if config != nil {
		if bList := extractStringList(config, "brokers"); len(bList) > 0 {
			r.brokers = bList
		} else if sList := extractStringList(config, "servers"); len(sList) > 0 {
			r.brokers = sList
		}
		if topic, ok := config["topic"].(string); ok && topic != "" {
			r.defaultTopic = topic
		}
		r.opts = parseKafkaOptions(config)
	}

	if !r.customWriter {
		if r.writer != nil {
			_ = r.writer.Close()
		}
		r.writer = newKafkaWireClientWithOptions(r.brokers, r.defaultTopic, "airmq-redpanda", r.opts)
	}

	log.Printf("[RedpandaSink] Initialized for brokers=%v, defaultTopic=%s, tls=%v, acks=%d",
		r.brokers, r.defaultTopic, r.opts.tlsEnabled, r.opts.acks)
	return nil
}

// SetWriter allows injecting a mock or concrete writer for testing/production.
func (r *RedpandaSink) SetWriter(w KafkaBatchWriter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.writer != nil && !r.customWriter {
		_ = r.writer.Close()
	}
	r.writer = w
	r.customWriter = true
}

func (r *RedpandaSink) SendBatch(ctx context.Context, records []*Record) ([]*Record, error) {
	r.mu.RLock()
	w := r.writer
	r.mu.RUnlock()

	if w == nil {
		return records, fmt.Errorf("redpanda sink: writer not initialized")
	}

	if err := w.WriteMessages(ctx, records); err != nil {
		var batchErr *kafkaBatchError
		if errors.As(err, &batchErr) && len(batchErr.failed) > 0 {
			return batchErr.failed, err
		}
		return records, err
	}

	return nil, nil
}

func (r *RedpandaSink) HealthCheck(ctx context.Context) error {
	return r.Ping(ctx)
}

func (r *RedpandaSink) Ping(ctx context.Context) error {
	r.mu.RLock()
	brokers := make([]string, len(r.brokers))
	copy(brokers, r.brokers)
	defaultTopic := r.defaultTopic
	opts := r.opts
	w := r.writer
	r.mu.RUnlock()

	if kw, ok := w.(*kafkaWireClient); ok && kw != nil {
		return kw.Ping(ctx)
	}
	return newKafkaWireClientWithOptions(brokers, defaultTopic, "airmq-redpanda-probe", opts).Ping(ctx)
}

// GetBrokers returns configured broker endpoints.
func (r *RedpandaSink) GetBrokers() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	res := make([]string, len(r.brokers))
	copy(res, r.brokers)
	return res
}

// UpdateBrokers hot-reloads broker endpoints.
func (r *RedpandaSink) UpdateBrokers(brokers []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(brokers) > 0 {
		r.brokers = append([]string(nil), brokers...)
		if !r.customWriter {
			if r.writer != nil {
				_ = r.writer.Close()
			}
			r.writer = newKafkaWireClientWithOptions(r.brokers, r.defaultTopic, "airmq-redpanda", r.opts)
		}
	}
}

func (r *RedpandaSink) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.writer != nil {
		err := r.writer.Close()
		if !r.customWriter {
			r.writer = nil
		}
		return err
	}
	return nil
}
