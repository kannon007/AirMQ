package server

import (
	"sync"
	"unsafe"
)

const connShardCount = 64

type connShardBody struct {
	mu sync.RWMutex
	m  map[string]*clientEntry
}

type connShard struct {
	connShardBody
	_ [(128 - unsafe.Sizeof(connShardBody{})%128) % 128]byte // exact 128B cache-line padding
}

// connTable is a 64-way sharded, cache-line-padded active client connection table.
// Replaces global sync.Map contention on high-throughput fanout and connect/disconnect storms.
type connTable struct {
	shards [connShardCount]connShard
}

func newConnTable() *connTable {
	ct := &connTable{}
	for i := range ct.shards {
		ct.shards[i].m = make(map[string]*clientEntry, 64)
	}
	return ct
}

func hashClientID(id string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(id); i++ {
		h ^= uint64(id[i])
		h *= 1099511628211
	}
	return h
}

func (ct *connTable) Load(clientID string) (*clientEntry, bool) {
	sh := &ct.shards[hashClientID(clientID)&(connShardCount-1)]
	sh.mu.RLock()
	e, ok := sh.m[clientID]
	sh.mu.RUnlock()
	return e, ok
}

func (ct *connTable) Store(clientID string, entry *clientEntry) {
	sh := &ct.shards[hashClientID(clientID)&(connShardCount-1)]
	sh.mu.Lock()
	sh.m[clientID] = entry
	sh.mu.Unlock()
}

func (ct *connTable) Delete(clientID string) {
	sh := &ct.shards[hashClientID(clientID)&(connShardCount-1)]
	sh.mu.Lock()
	delete(sh.m, clientID)
	sh.mu.Unlock()
}

func (ct *connTable) CompareAndDelete(clientID string, expected *clientEntry) bool {
	sh := &ct.shards[hashClientID(clientID)&(connShardCount-1)]
	sh.mu.Lock()
	cur, ok := sh.m[clientID]
	if ok && cur == expected {
		delete(sh.m, clientID)
		sh.mu.Unlock()
		return true
	}
	sh.mu.Unlock()
	return false
}

// Range iterates over a snapshot of entries per shard without holding locks across callbacks.
func (ct *connTable) Range(fn func(clientID string, entry *clientEntry) bool) {
	for i := range ct.shards {
		sh := &ct.shards[i]
		sh.mu.RLock()
		if len(sh.m) == 0 {
			sh.mu.RUnlock()
			continue
		}
		type kv struct {
			k string
			v *clientEntry
		}
		snap := make([]kv, 0, len(sh.m))
		for k, v := range sh.m {
			snap = append(snap, kv{k: k, v: v})
		}
		sh.mu.RUnlock()
		for _, item := range snap {
			if !fn(item.k, item.v) {
				return
			}
		}
	}
}
