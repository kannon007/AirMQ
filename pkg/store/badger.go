package store

import (
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

const badgerDeleteChunkSize = 500

// BadgerStore implements MessageStore and OfflineBatchStore on top of BadgerDB for crash-resilient persistence.
type BadgerStore struct {
	db         *badger.DB
	seq        uint64
	maxOffline atomic.Int64
	syncWrites atomic.Bool
	tracker    *offlineTracker
	stopGC     chan struct{}
	closeOnce  sync.Once
	closeErr   error
}

// NewBadgerStore opens or creates a BadgerDB at the specified directory.
func NewBadgerStore(dir string) (*BadgerStore, error) {
	opts := badger.DefaultOptions(dir).
		WithLoggingLevel(badger.ERROR).
		WithSyncWrites(false) // Async flush by default; configurable via SetSyncWrites

	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("failed to open badger store at %s: %w", dir, err)
	}

	bs := &BadgerStore{
		db:      db,
		tracker: newOfflineTracker(),
		stopGC:  make(chan struct{}),
	}
	bs.maxOffline.Store(DefaultMaxOfflinePerClient)
	bs.initSeq()

	// Start background ValueLog GC ticker (every 10 minutes)
	go bs.startGCLoop()

	return bs, nil
}

// SetMaxOfflinePerClient configures the maximum number of queued offline messages per client.
// Values <= 0 disable the per-client cap.
func (b *BadgerStore) SetMaxOfflinePerClient(limit int) {
	b.maxOffline.Store(int64(limit))
}

// SetSyncWrites configures whether mutating operations flush the BadgerDB WAL synchronously.
func (b *BadgerStore) SetSyncWrites(sync bool) {
	b.syncWrites.Store(sync)
}

func (b *BadgerStore) maybeSync() error {
	if b.syncWrites.Load() {
		return b.db.Sync()
	}
	return nil
}

func (b *BadgerStore) deleteKeysInChunks(keys [][]byte) error {
	for i := 0; i < len(keys); i += badgerDeleteChunkSize {
		end := i + badgerDeleteChunkSize
		if end > len(keys) {
			end = len(keys)
		}
		txn := b.db.NewTransaction(true)
		for _, k := range keys[i:end] {
			if err := txn.Delete(k); err != nil {
				txn.Discard()
				return err
			}
		}
		if err := txn.Commit(); err != nil {
			txn.Discard()
			return err
		}
	}
	if len(keys) > 0 {
		return b.maybeSync()
	}
	return nil
}

func (b *BadgerStore) initSeq() {
	maxSeq := uint64(time.Now().UnixNano())
	prefix := []byte("off:")
	_ = b.db.View(func(txn *badger.Txn) error {
		itOpts := badger.DefaultIteratorOptions
		itOpts.PrefetchValues = false
		it := txn.NewIterator(itOpts)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			if s, ok := parseOfflineSeq(it.Item().Key()); ok && s > maxSeq {
				maxSeq = s
			}
		}
		return nil
	})
	atomic.StoreUint64(&b.seq, maxSeq)
}

func (b *BadgerStore) startGCLoop() {
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			// Run ValueLog GC while more than 50% can be reclaimed
			for {
				if err := b.db.RunValueLogGC(0.5); err != nil {
					break
				}
			}
		case <-b.stopGC:
			return
		}
	}
}

// SetRetained stores or overwrites the retained message for topic.
func (b *BadgerStore) SetRetained(topic string, msg *protocol.PublishPacket) error {
	if msg == nil {
		return nil
	}
	stored := StoredMessage{
		Topic:      msg.Topic,
		Payload:    msg.Payload,
		QoS:        msg.QoS,
		Retain:     msg.Retain,
		PacketID:   msg.PacketID,
		Properties: msg.Properties,
		SavedAt:    time.Now().Unix(),
	}
	data, err := json.Marshal(stored)
	if err != nil {
		return err
	}

	key := []byte(fmt.Sprintf("ret:%s", topic))
	if err := b.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, data)
	}); err != nil {
		return err
	}
	return b.maybeSync()
}

// GetRetained returns the non-expired retained message for topic, or nil if absent/expired.
func (b *BadgerStore) GetRetained(topic string) (*protocol.PublishPacket, error) {
	key := []byte(fmt.Sprintf("ret:%s", topic))
	var pkt *protocol.PublishPacket
	expired := false
	now := time.Now().Unix()

	err := b.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			if err == badger.ErrKeyNotFound {
				return nil
			}
			return err
		}

		return item.Value(func(val []byte) error {
			var stored StoredMessage
			if err := json.Unmarshal(val, &stored); err != nil {
				return err
			}
			p, valid := FilterAndDecrementExpiry(&stored, now)
			if !valid {
				expired = true
				return nil
			}
			pkt = p
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	if expired {
		_ = b.db.Update(func(txn *badger.Txn) error {
			return txn.Delete(key)
		})
		return nil, nil
	}

	return pkt, nil
}

// DeleteRetained removes any retained message stored for topic.
func (b *BadgerStore) DeleteRetained(topic string) error {
	key := []byte(fmt.Sprintf("ret:%s", topic))
	if err := b.db.Update(func(txn *badger.Txn) error {
		return txn.Delete(key)
	}); err != nil {
		return err
	}
	return b.maybeSync()
}

// GetAllRetained returns all non-expired retained messages, deleting any expired entries encountered.
func (b *BadgerStore) GetAllRetained() ([]*protocol.PublishPacket, error) {
	var result []*protocol.PublishPacket
	var expiredKeys [][]byte
	prefix := []byte("ret:")
	now := time.Now().Unix()

	err := b.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			_ = item.Value(func(val []byte) error {
				var stored StoredMessage
				if err := json.Unmarshal(val, &stored); err == nil {
					if pkt, valid := FilterAndDecrementExpiry(&stored, now); valid {
						result = append(result, pkt)
					} else {
						expiredKeys = append(expiredKeys, item.KeyCopy(nil))
					}
				}
				return nil
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if len(expiredKeys) > 0 {
		if err := b.deleteKeysInChunks(expiredKeys); err != nil {
			return nil, err
		}
	}

	return result, nil
}

// StoreOffline appends an offline message for clientID, evicting the oldest entries
// when MaxOfflinePerClient is exceeded.
func (b *BadgerStore) StoreOffline(clientID string, msg *protocol.PublishPacket) error {
	if msg == nil {
		return nil
	}
	stored := StoredMessage{
		Topic:      msg.Topic,
		Payload:    msg.Payload,
		QoS:        msg.QoS,
		Retain:     msg.Retain,
		PacketID:   msg.PacketID,
		Properties: msg.Properties,
		SavedAt:    time.Now().Unix(),
	}
	data, err := json.Marshal(stored)
	if err != nil {
		return err
	}

	shard := b.tracker.shard(clientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	maxOff := int(b.maxOffline.Load())
	if maxOff > 0 {
		count, ok := shard.counts[clientID]
		if !ok {
			count, err = b.countOfflineLocked(clientID)
			if err != nil {
				return err
			}
			shard.counts[clientID] = count
		}
		if count >= maxOff {
			toDrop := count - maxOff + 1
			dropped, err := b.dropOldestOfflineLocked(clientID, toDrop)
			if err != nil {
				return err
			}
			count -= dropped
			if count < 0 {
				count = 0
			}
		}
		shard.counts[clientID] = count + 1
	}

	seq := atomic.AddUint64(&b.seq, 1)
	key := offlineKey(clientID, seq)
	if err := b.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, data)
	}); err != nil {
		return err
	}
	return b.maybeSync()
}

func (b *BadgerStore) countOfflineLocked(clientID string) (int, error) {
	prefix := offlinePrefix(clientID)
	count := 0
	err := b.db.View(func(txn *badger.Txn) error {
		itOpts := badger.DefaultIteratorOptions
		itOpts.PrefetchValues = false
		it := txn.NewIterator(itOpts)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			count++
		}
		return nil
	})
	return count, err
}

func (b *BadgerStore) dropOldestOfflineLocked(clientID string, n int) (int, error) {
	if n <= 0 {
		return 0, nil
	}
	prefix := offlinePrefix(clientID)
	keys := make([][]byte, 0, n)
	err := b.db.View(func(txn *badger.Txn) error {
		itOpts := badger.DefaultIteratorOptions
		itOpts.PrefetchValues = false
		it := txn.NewIterator(itOpts)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix) && len(keys) < n; it.Next() {
			keys = append(keys, it.Item().KeyCopy(nil))
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if len(keys) == 0 {
		return 0, nil
	}
	if err := b.deleteKeysInChunks(keys); err != nil {
		return 0, err
	}
	return len(keys), nil
}

// FetchOffline pops and returns all non-expired offline messages for clientID,
// deleting keys in bounded transaction chunks of 500.
func (b *BadgerStore) FetchOffline(clientID string) ([]*protocol.PublishPacket, error) {
	shard := b.tracker.shard(clientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	var result []*protocol.PublishPacket
	var keysToDelete [][]byte
	prefix := offlinePrefix(clientID)
	now := time.Now().Unix()

	err := b.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			keysToDelete = append(keysToDelete, item.KeyCopy(nil))

			_ = item.Value(func(val []byte) error {
				var stored StoredMessage
				if err := json.Unmarshal(val, &stored); err == nil {
					if pkt, valid := FilterAndDecrementExpiry(&stored, now); valid {
						result = append(result, pkt)
					}
				}
				return nil
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if err := b.deleteKeysInChunks(keysToDelete); err != nil {
		return nil, err
	}
	delete(shard.counts, clientID)

	return result, nil
}

// FetchOfflineBatch pops up to limit non-expired offline messages for clientID,
// deleting only the popped (and encountered expired) keys in chunks of 500, and reports whether more remain.
func (b *BadgerStore) FetchOfflineBatch(clientID string, limit int) ([]*protocol.PublishPacket, bool, error) {
	if limit <= 0 {
		return nil, false, nil
	}

	shard := b.tracker.shard(clientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	var result []*protocol.PublishPacket
	var keysToDelete [][]byte
	prefix := offlinePrefix(clientID)
	now := time.Now().Unix()
	hasMore := false

	err := b.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			if len(result) >= limit {
				hasMore = true
				break
			}
			item := it.Item()
			keysToDelete = append(keysToDelete, item.KeyCopy(nil))

			_ = item.Value(func(val []byte) error {
				var stored StoredMessage
				if err := json.Unmarshal(val, &stored); err == nil {
					if pkt, valid := FilterAndDecrementExpiry(&stored, now); valid {
						result = append(result, pkt)
					}
				}
				return nil
			})
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}

	if err := b.deleteKeysInChunks(keysToDelete); err != nil {
		return nil, false, err
	}

	if !hasMore {
		delete(shard.counts, clientID)
	} else if c, ok := shard.counts[clientID]; ok {
		c -= len(keysToDelete)
		if c < 0 {
			c = 0
		}
		shard.counts[clientID] = c
	}

	return result, hasMore, nil
}

// ClearOffline deletes all queued offline messages for clientID in bounded transaction chunks of 500.
func (b *BadgerStore) ClearOffline(clientID string) error {
	shard := b.tracker.shard(clientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	prefix := offlinePrefix(clientID)
	var keysToDelete [][]byte

	err := b.db.View(func(txn *badger.Txn) error {
		itOpts := badger.DefaultIteratorOptions
		itOpts.PrefetchValues = false
		it := txn.NewIterator(itOpts)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			keysToDelete = append(keysToDelete, it.Item().KeyCopy(nil))
		}
		return nil
	})
	if err != nil {
		return err
	}

	if err := b.deleteKeysInChunks(keysToDelete); err != nil {
		return err
	}
	delete(shard.counts, clientID)
	return nil
}

// SaveSession persists or updates a durable session snapshot.
func (b *BadgerStore) SaveSession(sess *PersistedSession) error {
	if sess == nil {
		return nil
	}
	data, err := json.Marshal(sess)
	if err != nil {
		return err
	}
	if err := b.db.Update(func(txn *badger.Txn) error {
		return txn.Set(sessionKey(sess.ClientID), data)
	}); err != nil {
		return err
	}
	return b.maybeSync()
}

// DeleteSession removes the persisted session for clientID.
func (b *BadgerStore) DeleteSession(clientID string) error {
	if err := b.db.Update(func(txn *badger.Txn) error {
		return txn.Delete(sessionKey(clientID))
	}); err != nil {
		return err
	}
	return b.maybeSync()
}

// LoadAllSessions returns all persisted sessions.
func (b *BadgerStore) LoadAllSessions() ([]*PersistedSession, error) {
	var res []*PersistedSession
	prefix := []byte("sess:")

	err := b.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			_ = it.Item().Value(func(val []byte) error {
				var sess PersistedSession
				if err := json.Unmarshal(val, &sess); err == nil {
					res = append(res, &sess)
				}
				return nil
			})
		}
		return nil
	})
	return res, err
}

// Close stops background GC and closes the BadgerDB instance.
func (b *BadgerStore) Close() error {
	b.closeOnce.Do(func() {
		close(b.stopGC)
		b.closeErr = b.db.Close()
	})
	return b.closeErr
}
