package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

// PebbleStore implements MessageStore and OfflineBatchStore on top of CockroachDB's Pebble LSM-tree.
type PebbleStore struct {
	db         *pebble.DB
	seq        uint64
	maxOffline atomic.Int64
	syncWrites atomic.Bool
	tracker    *offlineTracker
	closeOnce  sync.Once
	closeErr   error
}

// NewPebbleStore opens or creates a Pebble LSM-tree database at the specified directory.
func NewPebbleStore(dir string) (*PebbleStore, error) {
	opts := &pebble.Options{}
	db, err := pebble.Open(dir, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to open pebble store at %s: %w", dir, err)
	}

	ps := &PebbleStore{
		db:      db,
		tracker: newOfflineTracker(),
	}
	ps.maxOffline.Store(DefaultMaxOfflinePerClient)
	ps.initSeq()
	return ps, nil
}

// SetMaxOfflinePerClient configures the maximum number of queued offline messages per client.
// Values <= 0 disable the per-client cap.
func (p *PebbleStore) SetMaxOfflinePerClient(limit int) {
	p.maxOffline.Store(int64(limit))
}

// SetSyncWrites configures whether Pebble writes are synchronously fsynced to disk.
func (p *PebbleStore) SetSyncWrites(sync bool) {
	p.syncWrites.Store(sync)
}

func (p *PebbleStore) writeOpts() *pebble.WriteOptions {
	if p.syncWrites.Load() {
		return pebble.Sync
	}
	return pebble.NoSync
}

func (p *PebbleStore) initSeq() {
	maxSeq := uint64(time.Now().UnixNano())
	prefix := []byte("off:")
	iter, err := p.db.NewIter(nil)
	if err == nil {
		for iter.SeekGE(prefix); iter.Valid(); iter.Next() {
			if !bytes.HasPrefix(iter.Key(), prefix) {
				break
			}
			if s, ok := parseOfflineSeq(iter.Key()); ok && s > maxSeq {
				maxSeq = s
			}
		}
		_ = iter.Close()
	}
	atomic.StoreUint64(&p.seq, maxSeq)
}

// SetRetained stores or overwrites the retained message for topic.
func (p *PebbleStore) SetRetained(topic string, msg *protocol.PublishPacket) error {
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
	return p.db.Set(key, data, p.writeOpts())
}

// GetRetained returns the non-expired retained message for topic, or nil if absent/expired.
func (p *PebbleStore) GetRetained(topic string) (*protocol.PublishPacket, error) {
	key := []byte(fmt.Sprintf("ret:%s", topic))
	val, closer, err := p.db.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}

	var stored StoredMessage
	unmarshalErr := json.Unmarshal(val, &stored)
	_ = closer.Close()
	if unmarshalErr != nil {
		return nil, unmarshalErr
	}

	pkt, valid := FilterAndDecrementExpiry(&stored, time.Now().Unix())
	if !valid {
		_ = p.db.Delete(key, p.writeOpts())
		return nil, nil
	}
	return pkt, nil
}

// DeleteRetained removes any retained message stored for topic.
func (p *PebbleStore) DeleteRetained(topic string) error {
	key := []byte(fmt.Sprintf("ret:%s", topic))
	return p.db.Delete(key, p.writeOpts())
}

// GetAllRetained returns all non-expired retained messages, deleting any expired entries encountered.
func (p *PebbleStore) GetAllRetained() ([]*protocol.PublishPacket, error) {
	var result []*protocol.PublishPacket
	var expiredKeys [][]byte
	prefix := []byte("ret:")
	now := time.Now().Unix()

	iter, err := p.db.NewIter(nil)
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	for iter.SeekGE(prefix); iter.Valid(); iter.Next() {
		if !bytes.HasPrefix(iter.Key(), prefix) {
			break
		}
		var stored StoredMessage
		if err := json.Unmarshal(iter.Value(), &stored); err == nil {
			if pkt, valid := FilterAndDecrementExpiry(&stored, now); valid {
				result = append(result, pkt)
			} else {
				expiredKeys = append(expiredKeys, append([]byte(nil), iter.Key()...))
			}
		}
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}

	if len(expiredKeys) > 0 {
		batch := p.db.NewBatch()
		defer batch.Close()
		for _, k := range expiredKeys {
			if err := batch.Delete(k, nil); err != nil {
				return nil, err
			}
		}
		if err := batch.Commit(p.writeOpts()); err != nil {
			return nil, err
		}
	}

	return result, nil
}

// StoreOffline appends an offline message for clientID, evicting the oldest entries
// when MaxOfflinePerClient is exceeded.
func (p *PebbleStore) StoreOffline(clientID string, msg *protocol.PublishPacket) error {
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

	shard := p.tracker.shard(clientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	maxOff := int(p.maxOffline.Load())
	if maxOff > 0 {
		count, ok := shard.counts[clientID]
		if !ok {
			var err error
			count, err = p.countOfflineLocked(clientID)
			if err != nil {
				return err
			}
			shard.counts[clientID] = count
		}
		if count >= maxOff {
			toDrop := count - maxOff + 1
			dropped, err := p.dropOldestOfflineLocked(clientID, toDrop)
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

	seq := atomic.AddUint64(&p.seq, 1)
	key := offlineKey(clientID, seq)
	return p.db.Set(key, data, p.writeOpts())
}

func (p *PebbleStore) countOfflineLocked(clientID string) (int, error) {
	prefix := offlinePrefix(clientID)
	iter, err := p.db.NewIter(nil)
	if err != nil {
		return 0, err
	}
	defer iter.Close()

	count := 0
	for iter.SeekGE(prefix); iter.Valid(); iter.Next() {
		if !bytes.HasPrefix(iter.Key(), prefix) {
			break
		}
		count++
	}
	return count, iter.Error()
}

func (p *PebbleStore) dropOldestOfflineLocked(clientID string, n int) (int, error) {
	if n <= 0 {
		return 0, nil
	}
	prefix := offlinePrefix(clientID)
	iter, err := p.db.NewIter(nil)
	if err != nil {
		return 0, err
	}
	defer iter.Close()

	keys := make([][]byte, 0, n)
	for iter.SeekGE(prefix); iter.Valid() && len(keys) < n; iter.Next() {
		if !bytes.HasPrefix(iter.Key(), prefix) {
			break
		}
		keys = append(keys, append([]byte(nil), iter.Key()...))
	}
	if err := iter.Error(); err != nil {
		return 0, err
	}
	if len(keys) == 0 {
		return 0, nil
	}
	batch := p.db.NewBatch()
	defer batch.Close()
	for _, k := range keys {
		if err := batch.Delete(k, nil); err != nil {
			return 0, err
		}
	}
	if err := batch.Commit(p.writeOpts()); err != nil {
		return 0, err
	}
	return len(keys), nil
}

// FetchOffline pops and returns all non-expired offline messages for clientID.
func (p *PebbleStore) FetchOffline(clientID string) ([]*protocol.PublishPacket, error) {
	shard := p.tracker.shard(clientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	var result []*protocol.PublishPacket
	prefix := offlinePrefix(clientID)
	now := time.Now().Unix()

	iter, err := p.db.NewIter(nil)
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var keysToDelete [][]byte
	for iter.SeekGE(prefix); iter.Valid(); iter.Next() {
		if !bytes.HasPrefix(iter.Key(), prefix) {
			break
		}
		k := append([]byte(nil), iter.Key()...)
		keysToDelete = append(keysToDelete, k)

		var stored StoredMessage
		if err := json.Unmarshal(iter.Value(), &stored); err == nil {
			if pkt, valid := FilterAndDecrementExpiry(&stored, now); valid {
				result = append(result, pkt)
			}
		}
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}

	if len(keysToDelete) > 0 {
		batch := p.db.NewBatch()
		defer batch.Close()
		for _, k := range keysToDelete {
			if err := batch.Delete(k, nil); err != nil {
				return nil, err
			}
		}
		if err := batch.Commit(p.writeOpts()); err != nil {
			return nil, err
		}
	}
	delete(shard.counts, clientID)

	return result, nil
}

// FetchOfflineBatch pops up to limit non-expired offline messages for clientID,
// deleting only the popped (and encountered expired) keys, and reports whether more remain.
func (p *PebbleStore) FetchOfflineBatch(clientID string, limit int) ([]*protocol.PublishPacket, bool, error) {
	if limit <= 0 {
		return nil, false, nil
	}

	shard := p.tracker.shard(clientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	var result []*protocol.PublishPacket
	prefix := offlinePrefix(clientID)
	now := time.Now().Unix()

	iter, err := p.db.NewIter(nil)
	if err != nil {
		return nil, false, err
	}
	defer iter.Close()

	var keysToDelete [][]byte
	hasMore := false
	for iter.SeekGE(prefix); iter.Valid(); iter.Next() {
		if !bytes.HasPrefix(iter.Key(), prefix) {
			break
		}
		if len(result) >= limit {
			hasMore = true
			break
		}
		k := append([]byte(nil), iter.Key()...)
		keysToDelete = append(keysToDelete, k)

		var stored StoredMessage
		if err := json.Unmarshal(iter.Value(), &stored); err == nil {
			if pkt, valid := FilterAndDecrementExpiry(&stored, now); valid {
				result = append(result, pkt)
			}
		}
	}
	if err := iter.Error(); err != nil {
		return nil, false, err
	}

	if len(keysToDelete) > 0 {
		batch := p.db.NewBatch()
		defer batch.Close()
		for _, k := range keysToDelete {
			if err := batch.Delete(k, nil); err != nil {
				return nil, false, err
			}
		}
		if err := batch.Commit(p.writeOpts()); err != nil {
			return nil, false, err
		}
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

// ClearOffline deletes all queued offline messages for clientID.
func (p *PebbleStore) ClearOffline(clientID string) error {
	shard := p.tracker.shard(clientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	prefix := offlinePrefix(clientID)

	iter, err := p.db.NewIter(nil)
	if err != nil {
		return err
	}
	defer iter.Close()

	var keysToDelete [][]byte
	for iter.SeekGE(prefix); iter.Valid(); iter.Next() {
		if !bytes.HasPrefix(iter.Key(), prefix) {
			break
		}
		k := append([]byte(nil), iter.Key()...)
		keysToDelete = append(keysToDelete, k)
	}
	if err := iter.Error(); err != nil {
		return err
	}

	if len(keysToDelete) > 0 {
		batch := p.db.NewBatch()
		defer batch.Close()
		for _, k := range keysToDelete {
			if err := batch.Delete(k, nil); err != nil {
				return err
			}
		}
		if err := batch.Commit(p.writeOpts()); err != nil {
			return err
		}
	}
	delete(shard.counts, clientID)

	return nil
}

// SaveSession persists or updates a durable session snapshot.
func (p *PebbleStore) SaveSession(sess *PersistedSession) error {
	if sess == nil {
		return nil
	}
	data, err := json.Marshal(sess)
	if err != nil {
		return err
	}
	return p.db.Set(sessionKey(sess.ClientID), data, p.writeOpts())
}

// DeleteSession removes the persisted session for clientID.
func (p *PebbleStore) DeleteSession(clientID string) error {
	return p.db.Delete(sessionKey(clientID), p.writeOpts())
}

// LoadAllSessions returns all persisted sessions.
func (p *PebbleStore) LoadAllSessions() ([]*PersistedSession, error) {
	prefix := []byte("sess:")
	iter, err := p.db.NewIter(nil)
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var res []*PersistedSession
	for iter.SeekGE(prefix); iter.Valid(); iter.Next() {
		if !bytes.HasPrefix(iter.Key(), prefix) {
			break
		}
		var sess PersistedSession
		if err := json.Unmarshal(iter.Value(), &sess); err == nil {
			res = append(res, &sess)
		}
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}
	return res, nil
}

// Close closes the underlying Pebble database.
func (p *PebbleStore) Close() error {
	p.closeOnce.Do(func() {
		p.closeErr = p.db.Close()
	})
	return p.closeErr
}
