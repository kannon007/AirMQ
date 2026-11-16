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

	"mqtt/pkg/protocol"
)

// PebbleStore implements MessageStore on top of CockroachDB's Pebble LSM-tree.
type PebbleStore struct {
	db        *pebble.DB
	seq       uint64
	closeOnce sync.Once
	closeErr  error
}

// NewPebbleStore opens or creates a Pebble LSM-tree database at the specified directory.
func NewPebbleStore(dir string) (*PebbleStore, error) {
	opts := &pebble.Options{}
	db, err := pebble.Open(dir, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to open pebble store at %s: %w", dir, err)
	}

	ps := &PebbleStore{db: db}
	ps.initSeq()
	return ps, nil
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
	return p.db.Set(key, data, pebble.NoSync)
}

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
		_ = p.db.Delete(key, pebble.NoSync)
		return nil, nil
	}
	return pkt, nil
}

func (p *PebbleStore) DeleteRetained(topic string) error {
	key := []byte(fmt.Sprintf("ret:%s", topic))
	return p.db.Delete(key, pebble.NoSync)
}

func (p *PebbleStore) GetAllRetained() ([]*protocol.PublishPacket, error) {
	var result []*protocol.PublishPacket
	var expiredKeys [][]byte
	prefix := []byte("ret:")
	now := time.Now().Unix()

	iter, err := p.db.NewIter(nil)
	if err != nil {
		return nil, err
	}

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
	_ = iter.Close()

	if len(expiredKeys) > 0 {
		batch := p.db.NewBatch()
		for _, k := range expiredKeys {
			_ = batch.Delete(k, nil)
		}
		_ = batch.Commit(pebble.NoSync)
		_ = batch.Close()
	}

	return result, nil
}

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

	seq := atomic.AddUint64(&p.seq, 1)
	key := offlineKey(clientID, seq)
	return p.db.Set(key, data, pebble.NoSync)
}

func (p *PebbleStore) FetchOffline(clientID string) ([]*protocol.PublishPacket, error) {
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

	if len(keysToDelete) > 0 {
		batch := p.db.NewBatch()
		defer batch.Close()
		for _, k := range keysToDelete {
			_ = batch.Delete(k, nil)
		}
		_ = batch.Commit(pebble.NoSync)
	}

	return result, nil
}

func (p *PebbleStore) ClearOffline(clientID string) error {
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

	if len(keysToDelete) > 0 {
		batch := p.db.NewBatch()
		defer batch.Close()
		for _, k := range keysToDelete {
			_ = batch.Delete(k, nil)
		}
		return batch.Commit(pebble.NoSync)
	}

	return nil
}

func (p *PebbleStore) SaveSession(sess *PersistedSession) error {
	if sess == nil {
		return nil
	}
	data, err := json.Marshal(sess)
	if err != nil {
		return err
	}
	return p.db.Set(sessionKey(sess.ClientID), data, pebble.NoSync)
}

func (p *PebbleStore) DeleteSession(clientID string) error {
	return p.db.Delete(sessionKey(clientID), pebble.NoSync)
}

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
	return res, nil
}

func (p *PebbleStore) Close() error {
	p.closeOnce.Do(func() {
		p.closeErr = p.db.Close()
	})
	return p.closeErr
}
