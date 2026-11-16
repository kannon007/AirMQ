package store

import (
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"

	"mqtt/pkg/protocol"
)

// BadgerStore implements MessageStore on top of BadgerDB for crash-resilient persistence.
type BadgerStore struct {
	db        *badger.DB
	seq       uint64
	stopGC    chan struct{}
	closeOnce sync.Once
	closeErr  error
}

// NewBadgerStore opens or creates a BadgerDB at the specified directory.
func NewBadgerStore(dir string) (*BadgerStore, error) {
	opts := badger.DefaultOptions(dir).
		WithLoggingLevel(badger.ERROR).
		WithSyncWrites(false) // Async flush for high performance

	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("failed to open badger store at %s: %w", dir, err)
	}

	bs := &BadgerStore{
		db:     db,
		stopGC: make(chan struct{}),
	}
	bs.initSeq()

	// Start background ValueLog GC ticker (every 10 minutes)
	go bs.startGCLoop()

	return bs, nil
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
	return b.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, data)
	})
}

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

func (b *BadgerStore) DeleteRetained(topic string) error {
	key := []byte(fmt.Sprintf("ret:%s", topic))
	return b.db.Update(func(txn *badger.Txn) error {
		return txn.Delete(key)
	})
}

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
		_ = b.db.Update(func(txn *badger.Txn) error {
			for _, k := range expiredKeys {
				_ = txn.Delete(k)
			}
			return nil
		})
	}

	return result, nil
}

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

	seq := atomic.AddUint64(&b.seq, 1)
	key := offlineKey(clientID, seq)
	return b.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, data)
	})
}

func (b *BadgerStore) FetchOffline(clientID string) ([]*protocol.PublishPacket, error) {
	var result []*protocol.PublishPacket
	prefix := offlinePrefix(clientID)
	now := time.Now().Unix()

	err := b.db.Update(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		var keysToDelete [][]byte
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			key := item.KeyCopy(nil)
			keysToDelete = append(keysToDelete, key)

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

		for _, k := range keysToDelete {
			_ = txn.Delete(k)
		}
		return nil
	})

	return result, err
}

func (b *BadgerStore) ClearOffline(clientID string) error {
	prefix := offlinePrefix(clientID)
	return b.db.Update(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		var keysToDelete [][]byte
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			keysToDelete = append(keysToDelete, it.Item().KeyCopy(nil))
		}

		for _, k := range keysToDelete {
			_ = txn.Delete(k)
		}
		return nil
	})
}

func (b *BadgerStore) SaveSession(sess *PersistedSession) error {
	if sess == nil {
		return nil
	}
	data, err := json.Marshal(sess)
	if err != nil {
		return err
	}
	return b.db.Update(func(txn *badger.Txn) error {
		return txn.Set(sessionKey(sess.ClientID), data)
	})
}

func (b *BadgerStore) DeleteSession(clientID string) error {
	return b.db.Update(func(txn *badger.Txn) error {
		return txn.Delete(sessionKey(clientID))
	})
}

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

func (b *BadgerStore) Close() error {
	b.closeOnce.Do(func() {
		close(b.stopGC)
		b.closeErr = b.db.Close()
	})
	return b.closeErr
}
