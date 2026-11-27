package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
)

func init() {
	RegisterSink("kafka", func() Sink { return NewKafkaSink() })
}

// KafkaBatchWriter defines the interface for delivering batches to a Kafka cluster.
type KafkaBatchWriter interface {
	WriteMessages(ctx context.Context, records []*Record) error
	Close() error
}

// KafkaSink delivers records to an Apache Kafka cluster via pure-Go Kafka wire protocol.
type KafkaSink struct {
	mu           sync.RWMutex
	brokers      []string
	defaultTopic string
	opts         kafkaWireOptions
	writer       KafkaBatchWriter
	customWriter bool
}

func NewKafkaSink() *KafkaSink {
	return &KafkaSink{
		brokers:      []string{"127.0.0.1:9092"},
		defaultTopic: "mqtt.telemetry",
		opts:         defaultKafkaOptions(),
	}
}

func (k *KafkaSink) Name() string {
	return "kafka"
}

func (k *KafkaSink) Init(ctx context.Context, config map[string]any) error {
	k.mu.Lock()
	defer k.mu.Unlock()

	if config != nil {
		if bList := extractStringList(config, "brokers"); len(bList) > 0 {
			k.brokers = bList
		} else if sList := extractStringList(config, "servers"); len(sList) > 0 {
			k.brokers = sList
		}
		if topic, ok := config["topic"].(string); ok && topic != "" {
			k.defaultTopic = topic
		}
		k.opts = parseKafkaOptions(config)
	}

	if !k.customWriter {
		if k.writer != nil {
			_ = k.writer.Close()
		}
		k.writer = newKafkaWireClientWithOptions(k.brokers, k.defaultTopic, "airmq-kafka", k.opts)
	}

	log.Printf("[KafkaSink] Initialized for brokers=%v, defaultTopic=%s, tls=%v, acks=%d",
		k.brokers, k.defaultTopic, k.opts.tlsEnabled, k.opts.acks)
	return nil
}

// SetWriter allows injecting a mock or concrete Kafka client for testing/production.
func (k *KafkaSink) SetWriter(w KafkaBatchWriter) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.writer != nil && !k.customWriter {
		_ = k.writer.Close()
	}
	k.writer = w
	k.customWriter = true
}

func (k *KafkaSink) SendBatch(ctx context.Context, records []*Record) ([]*Record, error) {
	k.mu.RLock()
	w := k.writer
	k.mu.RUnlock()

	if w == nil {
		return records, fmt.Errorf("kafka sink: writer not initialized")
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

func (k *KafkaSink) HealthCheck(ctx context.Context) error {
	return k.Ping(ctx)
}

func (k *KafkaSink) Ping(ctx context.Context) error {
	k.mu.RLock()
	brokers := make([]string, len(k.brokers))
	copy(brokers, k.brokers)
	defaultTopic := k.defaultTopic
	opts := k.opts
	w := k.writer
	k.mu.RUnlock()

	if kw, ok := w.(*kafkaWireClient); ok && kw != nil {
		return kw.Ping(ctx)
	}
	return newKafkaWireClientWithOptions(brokers, defaultTopic, "airmq-kafka-probe", opts).Ping(ctx)
}

// GetBrokers returns configured broker endpoints.
func (k *KafkaSink) GetBrokers() []string {
	k.mu.RLock()
	defer k.mu.RUnlock()
	res := make([]string, len(k.brokers))
	copy(res, k.brokers)
	return res
}

// UpdateBrokers hot-reloads broker endpoints.
func (k *KafkaSink) UpdateBrokers(brokers []string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if len(brokers) > 0 {
		k.brokers = append([]string(nil), brokers...)
		if !k.customWriter {
			if k.writer != nil {
				_ = k.writer.Close()
			}
			k.writer = newKafkaWireClientWithOptions(k.brokers, k.defaultTopic, "airmq-kafka", k.opts)
		}
	}
}

func (k *KafkaSink) Close() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.writer != nil {
		err := k.writer.Close()
		if !k.customWriter {
			k.writer = nil
		}
		return err
	}
	return nil
}
