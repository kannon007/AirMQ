package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

const (
	fileStoreMagic   uint32 = 0x4149524D // "AIRM"
	fileStoreVersion uint16 = 1

	walOpSetRetained    byte = 1
	walOpDelRetained    byte = 2
	walOpSaveSession    byte = 3
	walOpDelSession     byte = 4
	walOpAdvanceOffline byte = 5

	defaultOfflineSegmentBytes int64 = 16 * 1024 * 1024 // 16 MiB per offline segment
	defaultCompactWALBytes     int64 = 4 * 1024 * 1024  // compact state.wal every 4 MiB
)

type offlineRef struct {
	seq    uint64
	segID  uint64
	offset int64
	length uint32
}

// FileStore is a purpose-built, zero-dependency pure-Go binary storage engine for MQTT.
//
// Architecture:
//   - Retained messages & persistent sessions live in memory for O(1) reads, backed by
//     CRC32-framed binary WAL (state.wal) + atomic snapshot compaction (state.snap).
//   - Per-client offline FIFO queues are appended sequentially to segmented binary log files
//     (off_<segID>.seg) and popped via direct O(k) ReadAt offsets with zero LSM tombstones;
//     closed segments whose live reference count drops to zero are unlinked immediately.
type FileStore struct {
	dir           string
	segmentBytes  int64
	compactBytes  int64
	maxOffline    atomic.Int64
	syncWrites    atomic.Bool
	closed        atomic.Bool
	closeOnce     sync.Once
	closeErr      error

	mu            sync.RWMutex
	retained      map[string]*StoredMessage
	sessions      map[string]*PersistedSession
	offlineMinSeq map[string]uint64 // clientID -> minimum live seq (seq < minSeq was popped/cleared)
	offline       map[string][]offlineRef

	walFile *os.File
	walSize int64

	nextSeq      uint64
	activeSegID  uint64
	activeSegOff int64
	segFiles     map[uint64]*os.File
	segLive      map[uint64]int
}

// NewFileStore opens or creates a binary FileStore at dir, replaying state.snap, state.wal,
// and segmented offline queues with automatic CRC32 tail-corruption recovery.
func NewFileStore(dir string) (*FileStore, error) {
	if dir == "" {
		return nil, errors.New("store: data directory must not be empty")
	}
	info, err := os.Stat(dir)
	if err == nil && !info.IsDir() {
		return nil, fmt.Errorf("store: path %q exists and is not a directory", dir)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("store: failed to create directory %q: %w", dir, err)
	}

	fs := &FileStore{
		dir:           dir,
		segmentBytes:  defaultOfflineSegmentBytes,
		compactBytes:  defaultCompactWALBytes,
		retained:      make(map[string]*StoredMessage),
		sessions:      make(map[string]*PersistedSession),
		offlineMinSeq: make(map[string]uint64),
		offline:       make(map[string][]offlineRef),
		segFiles:      make(map[uint64]*os.File),
		segLive:       make(map[uint64]int),
	}
	fs.maxOffline.Store(DefaultMaxOfflinePerClient)

	if err := fs.recover(); err != nil {
		_ = fs.Close()
		return nil, err
	}
	return fs, nil
}

// SetMaxOfflinePerClient configures the maximum number of queued offline messages per client.
// Values <= 0 disable the per-client cap.
func (f *FileStore) SetMaxOfflinePerClient(limit int) {
	f.maxOffline.Store(int64(limit))
}

// SetSyncWrites configures whether state WAL and offline segment writes call fsync synchronously.
func (f *FileStore) SetSyncWrites(sync bool) {
	f.syncWrites.Store(sync)
}

func (f *FileStore) snapPath() string { return filepath.Join(f.dir, "state.snap") }
func (f *FileStore) walPath() string  { return filepath.Join(f.dir, "state.wal") }
func (f *FileStore) segPath(id uint64) string {
	return filepath.Join(f.dir, fmt.Sprintf("off_%016d.seg", id))
}

func (f *FileStore) recover() error {
	// 1. Load state snapshot if present
	if err := f.loadSnapshot(); err != nil {
		return err
	}

	// 2. Open and replay state.wal (truncating any torn tail frame)
	wf, err := os.OpenFile(f.walPath(), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("store: open state.wal: %w", err)
	}
	f.walFile = wf
	if err := f.replayWAL(); err != nil {
		return err
	}

	// 3. Scan existing off_*.seg files in ascending segment ID order
	if err := f.recoverSegments(); err != nil {
		return err
	}

	return nil
}

func (f *FileStore) loadSnapshot() error {
	raw, err := os.ReadFile(f.snapPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("store: read state.snap: %w", err)
	}
	if len(raw) < 14 {
		return fmt.Errorf("store: corrupt state.snap: %w", ErrCorruptRecord)
	}
	magic := binary.BigEndian.Uint32(raw[0:4])
	ver := binary.BigEndian.Uint16(raw[4:6])
	payloadLen := binary.BigEndian.Uint32(raw[6:10])
	expectedCRC := binary.BigEndian.Uint32(raw[10:14])
	if magic != fileStoreMagic || ver != fileStoreVersion || int(payloadLen) != len(raw)-14 {
		return fmt.Errorf("store: invalid state.snap header: %w", ErrCorruptRecord)
	}
	payload := raw[14:]
	if !verifyFrame(payload, expectedCRC) {
		return fmt.Errorf("store: state.snap checksum mismatch: %w", ErrCorruptRecord)
	}

	r := binReader{data: payload}
	retCnt, err := r.readUint32()
	if err != nil {
		return err
	}
	for i := uint32(0); i < retCnt; i++ {
		topic, err := r.readString()
		if err != nil {
			return err
		}
		sm, err := r.readStoredMessage()
		if err != nil {
			return err
		}
		f.retained[topic] = sm
	}

	sessCnt, err := r.readUint32()
	if err != nil {
		return err
	}
	for i := uint32(0); i < sessCnt; i++ {
		sess, err := r.readPersistedSession()
		if err != nil {
			return err
		}
		f.sessions[sess.ClientID] = sess
	}

	minCnt, err := r.readUint32()
	if err != nil {
		return err
	}
	for i := uint32(0); i < minCnt; i++ {
		cid, err := r.readString()
		if err != nil {
			return err
		}
		minSeq, err := r.readUint64()
		if err != nil {
			return err
		}
		f.offlineMinSeq[cid] = minSeq
		if minSeq > f.nextSeq {
			f.nextSeq = minSeq
		}
	}
	return nil
}

func (f *FileStore) replayWAL() error {
	stat, err := f.walFile.Stat()
	if err != nil {
		return err
	}
	size := stat.Size()
	var pos int64
	var hdr [8]byte

	for pos < size {
		if _, err := f.walFile.ReadAt(hdr[:], pos); err != nil {
			break
		}
		frameLen := int64(binary.BigEndian.Uint32(hdr[0:4]))
		expectedCRC := binary.BigEndian.Uint32(hdr[4:8])
		if frameLen <= 0 || pos+8+frameLen > size {
			// Torn tail record after crash; truncate cleanly
			break
		}
		payload := make([]byte, frameLen)
		if _, err := f.walFile.ReadAt(payload, pos+8); err != nil {
			break
		}
		if !verifyFrame(payload, expectedCRC) {
			break
		}
		if err := f.applyWALPayload(payload); err != nil {
			break
		}
		pos += 8 + frameLen
	}

	if pos < size {
		if err := f.walFile.Truncate(pos); err != nil {
			return fmt.Errorf("store: truncate torn state.wal: %w", err)
		}
	}
	if _, err := f.walFile.Seek(pos, io.SeekStart); err != nil {
		return err
	}
	f.walSize = pos
	return nil
}

func (f *FileStore) applyWALPayload(payload []byte) error {
	r := binReader{data: payload}
	op, err := r.readByte()
	if err != nil {
		return err
	}
	switch op {
	case walOpSetRetained:
		topic, err := r.readString()
		if err != nil {
			return err
		}
		sm, err := r.readStoredMessage()
		if err != nil {
			return err
		}
		f.retained[topic] = sm
	case walOpDelRetained:
		topic, err := r.readString()
		if err != nil {
			return err
		}
		delete(f.retained, topic)
	case walOpSaveSession:
		sess, err := r.readPersistedSession()
		if err != nil {
			return err
		}
		f.sessions[sess.ClientID] = sess
	case walOpDelSession:
		cid, err := r.readString()
		if err != nil {
			return err
		}
		delete(f.sessions, cid)
	case walOpAdvanceOffline:
		cid, err := r.readString()
		if err != nil {
			return err
		}
		minSeq, err := r.readUint64()
		if err != nil {
			return err
		}
		if minSeq > f.offlineMinSeq[cid] {
			f.offlineMinSeq[cid] = minSeq
		}
		if minSeq > f.nextSeq {
			f.nextSeq = minSeq
		}
	default:
		return ErrCorruptRecord
	}
	return nil
}

func (f *FileStore) recoverSegments() error {
	entries, err := os.ReadDir(f.dir)
	if err != nil {
		return err
	}
	var segIDs []uint64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasPrefix(name, "off_") || !strings.HasSuffix(name, ".seg") {
			continue
		}
		numStr := strings.TrimSuffix(strings.TrimPrefix(name, "off_"), ".seg")
		id, err := strconv.ParseUint(numStr, 10, 64)
		if err != nil {
			continue
		}
		segIDs = append(segIDs, id)
	}
	sort.Slice(segIDs, func(i, j int) bool { return segIDs[i] < segIDs[j] })

	var hdr [8]byte
	for idx, segID := range segIDs {
		sf, err := os.OpenFile(f.segPath(segID), os.O_RDWR, 0o644)
		if err != nil {
			return fmt.Errorf("store: open segment %d: %w", segID, err)
		}
		stat, err := sf.Stat()
		if err != nil {
			_ = sf.Close()
			return err
		}
		size := stat.Size()
		var pos int64
		live := 0

		for pos < size {
			if _, err := sf.ReadAt(hdr[:], pos); err != nil {
				break
			}
			frameLen := int64(binary.BigEndian.Uint32(hdr[0:4]))
			expectedCRC := binary.BigEndian.Uint32(hdr[4:8])
			if frameLen <= 0 || pos+8+frameLen > size {
				break
			}
			payload := make([]byte, frameLen)
			if _, err := sf.ReadAt(payload, pos+8); err != nil {
				break
			}
			if !verifyFrame(payload, expectedCRC) {
				break
			}
			r := binReader{data: payload}
			seq, err := r.readUint64()
			if err != nil {
				break
			}
			cid, err := r.readString()
			if err != nil {
				break
			}
			if seq > f.nextSeq {
				f.nextSeq = seq
			}
			if seq >= f.offlineMinSeq[cid] {
				f.offline[cid] = append(f.offline[cid], offlineRef{
					seq:    seq,
					segID:  segID,
					offset: pos,
					length: uint32(8 + frameLen),
				})
				live++
			}
			pos += 8 + frameLen
		}

		isLast := idx == len(segIDs)-1
		if pos < size {
			_ = sf.Truncate(pos)
		}

		if live == 0 && !isLast {
			_ = sf.Close()
			_ = os.Remove(f.segPath(segID))
			continue
		}

		f.segFiles[segID] = sf
		f.segLive[segID] = live
		if isLast {
			f.activeSegID = segID
			f.activeSegOff = pos
		}
	}

	if f.activeSegID == 0 {
		if err := f.openNewSegmentLocked(1); err != nil {
			return err
		}
	}
	return nil
}

func (f *FileStore) openNewSegmentLocked(segID uint64) error {
	sf, err := os.OpenFile(f.segPath(segID), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("store: create offline segment %d: %w", segID, err)
	}
	f.segFiles[segID] = sf
	f.segLive[segID] = 0
	f.activeSegID = segID
	f.activeSegOff = 0
	return nil
}

func (f *FileStore) appendWALLocked(payload []byte) error {
	if f.closed.Load() || f.walFile == nil {
		return errors.New("store: file store closed")
	}
	frame := wrapFrame(payload)
	n, err := f.walFile.WriteAt(frame, f.walSize)
	if err != nil {
		return err
	}
	f.walSize += int64(n)
	if f.syncWrites.Load() {
		if err := f.walFile.Sync(); err != nil {
			return err
		}
	}
	if f.walSize >= f.compactBytes {
		_ = f.compactStateLocked()
	}
	return nil
}

func (f *FileStore) compactStateLocked() error {
	var w binWriter
	w.writeUint32(uint32(len(f.retained)))
	for topic, sm := range f.retained {
		w.writeString(topic)
		w.writeStoredMessage(sm)
	}
	w.writeUint32(uint32(len(f.sessions)))
	for _, sess := range f.sessions {
		w.writePersistedSession(sess)
	}
	w.writeUint32(uint32(len(f.offlineMinSeq)))
	for cid, minSeq := range f.offlineMinSeq {
		w.writeString(cid)
		w.writeUint64(minSeq)
	}

	header := make([]byte, 14+len(w.buf))
	binary.BigEndian.PutUint32(header[0:4], fileStoreMagic)
	binary.BigEndian.PutUint16(header[4:6], fileStoreVersion)
	binary.BigEndian.PutUint32(header[6:10], uint32(len(w.buf)))
	binary.BigEndian.PutUint32(header[10:14], crc32.ChecksumIEEE(w.buf))
	copy(header[14:], w.buf)

	tmpPath := f.snapPath() + ".tmp"
	tf, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := tf.Write(header); err != nil {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tf.Sync(); err != nil {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tf.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, f.snapPath()); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	// Truncate state.wal now that snapshot contains all state
	if err := f.walFile.Truncate(0); err != nil {
		return err
	}
	if _, err := f.walFile.Seek(0, io.SeekStart); err != nil {
		return err
	}
	f.walSize = 0
	return nil
}

func (f *FileStore) reclaimSegmentLocked(segID uint64) {
	if segID == f.activeSegID {
		return
	}
	if f.segLive[segID] > 0 {
		return
	}
	if sf, ok := f.segFiles[segID]; ok {
		_ = sf.Close()
		delete(f.segFiles, segID)
	}
	delete(f.segLive, segID)
	_ = os.Remove(f.segPath(segID))
}

func (f *FileStore) readOfflineRefLocked(ref offlineRef) (*StoredMessage, error) {
	sf, ok := f.segFiles[ref.segID]
	if !ok || sf == nil {
		return nil, ErrCorruptRecord
	}
	buf := make([]byte, ref.length)
	if _, err := sf.ReadAt(buf, ref.offset); err != nil {
		return nil, err
	}
	if len(buf) < 8 {
		return nil, ErrCorruptRecord
	}
	frameLen := binary.BigEndian.Uint32(buf[0:4])
	expectedCRC := binary.BigEndian.Uint32(buf[4:8])
	if int(frameLen) != len(buf)-8 || !verifyFrame(buf[8:], expectedCRC) {
		return nil, ErrCorruptRecord
	}
	r := binReader{data: buf[8:]}
	if _, err := r.readUint64(); err != nil { // seq
		return nil, err
	}
	if _, err := r.readString(); err != nil { // clientID
		return nil, err
	}
	return r.readStoredMessage()
}

// SetRetained stores or overwrites the retained message for topic.
func (f *FileStore) SetRetained(topic string, msg *protocol.PublishPacket) error {
	if msg == nil {
		return nil
	}
	sm := toStoredMessage(msg, time.Now().Unix())
	var w binWriter
	w.writeByte(walOpSetRetained)
	w.writeString(topic)
	w.writeStoredMessage(sm)

	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.appendWALLocked(w.buf); err != nil {
		return err
	}
	f.retained[topic] = sm
	return nil
}

// GetRetained returns the non-expired retained message for topic, or nil if absent/expired.
func (f *FileStore) GetRetained(topic string) (*protocol.PublishPacket, error) {
	now := time.Now().Unix()
	f.mu.RLock()
	sm, ok := f.retained[topic]
	if !ok {
		f.mu.RUnlock()
		return nil, nil
	}
	pkt, valid := FilterAndDecrementExpiry(sm, now)
	f.mu.RUnlock()

	if !valid {
		_ = f.DeleteRetained(topic)
		return nil, nil
	}
	return pkt, nil
}

// DeleteRetained removes any retained message stored for topic.
func (f *FileStore) DeleteRetained(topic string) error {
	var w binWriter
	w.writeByte(walOpDelRetained)
	w.writeString(topic)

	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.retained[topic]; !ok {
		return nil
	}
	if err := f.appendWALLocked(w.buf); err != nil {
		return err
	}
	delete(f.retained, topic)
	return nil
}

// GetAllRetained returns all non-expired retained messages.
func (f *FileStore) GetAllRetained() ([]*protocol.PublishPacket, error) {
	now := time.Now().Unix()
	f.mu.RLock()
	res := make([]*protocol.PublishPacket, 0, len(f.retained))
	var expired []string
	for topic, sm := range f.retained {
		if pkt, valid := FilterAndDecrementExpiry(sm, now); valid {
			res = append(res, pkt)
		} else {
			expired = append(expired, topic)
		}
	}
	f.mu.RUnlock()

	for _, topic := range expired {
		_ = f.DeleteRetained(topic)
	}
	return res, nil
}

// StoreOffline appends an offline message for clientID to the active binary segment file.
// If MaxOfflinePerClient is reached, the oldest queued entries for clientID are evicted.
func (f *FileStore) StoreOffline(clientID string, msg *protocol.PublishPacket) error {
	if msg == nil {
		return nil
	}
	sm := toStoredMessage(msg, time.Now().Unix())

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed.Load() {
		return errors.New("store: file store closed")
	}

	f.nextSeq++
	seq := f.nextSeq

	var w binWriter
	w.writeUint64(seq)
	w.writeString(clientID)
	w.writeStoredMessage(sm)
	frame := wrapFrame(w.buf)

	if f.activeSegOff > 0 && f.activeSegOff+int64(len(frame)) > f.segmentBytes {
		prevID := f.activeSegID
		if err := f.openNewSegmentLocked(prevID + 1); err != nil {
			return err
		}
		f.reclaimSegmentLocked(prevID)
	}

	sf := f.segFiles[f.activeSegID]
	off := f.activeSegOff
	n, err := sf.WriteAt(frame, off)
	if err != nil {
		return err
	}
	f.activeSegOff += int64(n)
	if f.syncWrites.Load() {
		if err := sf.Sync(); err != nil {
			return err
		}
	}

	f.segLive[f.activeSegID]++
	q := append(f.offline[clientID], offlineRef{
		seq:    seq,
		segID:  f.activeSegID,
		offset: off,
		length: uint32(n),
	})

	if maxCap := int(f.maxOffline.Load()); maxCap > 0 && len(q) > maxCap {
		drop := len(q) - maxCap
		var lastDroppedSeq uint64
		for i := 0; i < drop; i++ {
			ref := q[i]
			lastDroppedSeq = ref.seq
			f.segLive[ref.segID]--
			f.reclaimSegmentLocked(ref.segID)
		}
		copy(q, q[drop:])
		q = q[:len(q)-drop]
		if lastDroppedSeq+1 > f.offlineMinSeq[clientID] {
			f.offlineMinSeq[clientID] = lastDroppedSeq + 1
			var aw binWriter
			aw.writeByte(walOpAdvanceOffline)
			aw.writeString(clientID)
			aw.writeUint64(lastDroppedSeq + 1)
			_ = f.appendWALLocked(aw.buf)
		}
	}
	f.offline[clientID] = q
	return nil
}

// FetchOffline pops and returns all non-expired offline messages for clientID.
func (f *FileStore) FetchOffline(clientID string) ([]*protocol.PublishPacket, error) {
	msgs, _, err := f.FetchOfflineBatch(clientID, 0)
	return msgs, err
}

// FetchOfflineBatch pops up to limit non-expired offline messages for clientID (limit <= 0 pops all),
// advancing the client's durable watermark and reclaiming emptied segment files immediately.
func (f *FileStore) FetchOfflineBatch(clientID string, limit int) ([]*protocol.PublishPacket, bool, error) {
	now := time.Now().Unix()

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed.Load() {
		return nil, false, errors.New("store: file store closed")
	}

	q := f.offline[clientID]
	if len(q) == 0 {
		return nil, false, nil
	}

	capHint := len(q)
	if limit > 0 && limit < capHint {
		capHint = limit
	}
	res := make([]*protocol.PublishPacket, 0, capHint)
	consumed := 0
	var lastConsumedSeq uint64

	for consumed < len(q) && (limit <= 0 || len(res) < limit) {
		ref := q[consumed]
		consumed++
		lastConsumedSeq = ref.seq

		sm, err := f.readOfflineRefLocked(ref)
		f.segLive[ref.segID]--
		f.reclaimSegmentLocked(ref.segID)
		if err != nil {
			continue
		}
		if pkt, valid := FilterAndDecrementExpiry(sm, now); valid {
			res = append(res, pkt)
		}
	}

	var hasMore bool
	if consumed >= len(q) {
		delete(f.offline, clientID)
		hasMore = false
	} else {
		rem := len(q) - consumed
		copy(q, q[consumed:])
		f.offline[clientID] = q[:rem]
		hasMore = true
	}

	if lastConsumedSeq+1 > f.offlineMinSeq[clientID] {
		f.offlineMinSeq[clientID] = lastConsumedSeq + 1
		var aw binWriter
		aw.writeByte(walOpAdvanceOffline)
		aw.writeString(clientID)
		aw.writeUint64(lastConsumedSeq + 1)
		if err := f.appendWALLocked(aw.buf); err != nil {
			return res, hasMore, err
		}
	}

	return res, hasMore, nil
}

// ClearOffline deletes all queued offline messages for clientID.
func (f *FileStore) ClearOffline(clientID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed.Load() {
		return errors.New("store: file store closed")
	}
	q := f.offline[clientID]
	if len(q) == 0 {
		return nil
	}
	var lastSeq uint64
	for _, ref := range q {
		lastSeq = ref.seq
		f.segLive[ref.segID]--
		f.reclaimSegmentLocked(ref.segID)
	}
	delete(f.offline, clientID)

	if lastSeq+1 > f.offlineMinSeq[clientID] {
		f.offlineMinSeq[clientID] = lastSeq + 1
		var aw binWriter
		aw.writeByte(walOpAdvanceOffline)
		aw.writeString(clientID)
		aw.writeUint64(lastSeq + 1)
		return f.appendWALLocked(aw.buf)
	}
	return nil
}

// SaveSession persists or updates a durable session snapshot.
func (f *FileStore) SaveSession(sess *PersistedSession) error {
	if sess == nil {
		return nil
	}
	cp := clonePersistedSession(sess)
	var w binWriter
	w.writeByte(walOpSaveSession)
	w.writePersistedSession(cp)

	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.appendWALLocked(w.buf); err != nil {
		return err
	}
	f.sessions[cp.ClientID] = cp
	return nil
}

// DeleteSession removes the persisted session for clientID.
func (f *FileStore) DeleteSession(clientID string) error {
	var w binWriter
	w.writeByte(walOpDelSession)
	w.writeString(clientID)

	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.sessions[clientID]; !ok {
		return nil
	}
	if err := f.appendWALLocked(w.buf); err != nil {
		return err
	}
	delete(f.sessions, clientID)
	return nil
}

// LoadAllSessions returns all persisted sessions.
func (f *FileStore) LoadAllSessions() ([]*PersistedSession, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	res := make([]*PersistedSession, 0, len(f.sessions))
	for _, sess := range f.sessions {
		res = append(res, clonePersistedSession(sess))
	}
	return res, nil
}

// Close flushes and closes all open WAL and segment file handles. Safe to call multiple times.
func (f *FileStore) Close() error {
	f.closeOnce.Do(func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.closed.Store(true)

		var firstErr error
		if f.walFile != nil {
			if f.syncWrites.Load() {
				_ = f.walFile.Sync()
			}
			if err := f.walFile.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			f.walFile = nil
		}
		for id, sf := range f.segFiles {
			if sf != nil {
				if f.syncWrites.Load() {
					_ = sf.Sync()
				}
				if err := sf.Close(); err != nil && firstErr == nil {
					firstErr = err
				}
			}
			delete(f.segFiles, id)
		}
		f.closeErr = firstErr
	})
	return f.closeErr
}
