// Package store defines the MessageStore, OfflineBatchStore, and RetainedMetaStore
// persistence interfaces and provides built-in pure-Go implementations (MemoryStore
// and the zero-dependency binary FileStore) for MQTT retained messages, per-client
// offline message queues, and durable sessions.
package store
