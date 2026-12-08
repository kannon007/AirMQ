package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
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
	fileStoreMagic   uint32 = 0x414D5332 // "AMS2"
	fileStoreVersion uint16 = 2

	walOpSetRetained    byte = 1
	walOpDelRetained    byte = 2
	walOpSaveSession    byte = 3
	walOpDelSession     byte = 4
	walOpAdvanceOffline byte = 5

	defaultOfflineSegmentBytes int64 = 16 * 1024 * 1024 // 16 MiB per offline segment
	defaultCompactWALBytes     int64 = 4 * 1024 * 1024  // compact state.wal every 4 MiB

	maxOpenReadSegs        = 32
	sparseCompactMinClosed = 4

	compactInitialBackoff = 100 * time.Millisecond
	compactMaxBackoff     = 30 * time.Second
)

// FileStoreOptions configures FileStore behavior before recovery runs.
type FileStoreOptions struct {
	SyncWrites          bool
	MaxOfflinePerClient int
	SegmentBytes        int64
	CompactBytes        int64
}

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
//     CRC32-framed binary WAL (state.wal) + decoupled atomic snapshot compaction (state.snap).
//   - Per-client offline FIFO queues are appended sequentially to segmented binary log files
//     (off_<segID>.seg) and popped via a bounded read-only FD cache with direct O(k) ReadAt
//     offsets; closed segments whose live reference count drops to zero are unlinked immediately,
//     and sparse closed segments (<25% live when >4 closed) are compacted into the active segment.
type FileStore struct {
	dir          string
	segmentBytes int64
	compactBytes int64
	maxOffline   atomic.Int64
	syncWrites   atomic.Bool
	closed       atomic.Bool
	closeOnce    sync.Once
	closeErr     error

	mu            sync.RWMutex
	retained      map[string]*StoredMessage
	sessions      map[string]*PersistedSession
	offlineMinSeq map[string]uint64 // clientID -> minimum live seq (seq < minSeq was popped/cleared)
	offline       map[string][]offlineRef

	walFile     *os.File
	walSize     int64
	walDirty    bool
	walWriteGen uint64

	compacting       atomic.Bool
	compactWg        sync.WaitGroup
	compactBackoff   time.Duration
	compactNextRetry time.Time
	renameFunc       func(oldpath, newpath string) error // overridable in tests

	nextSeq       uint64
	activeSegID   uint64
	activeSegOff  int64
	activeSegFile *os.File
	segDirty      bool

	readSegFiles map[uint64]*os.File
	readSegOrder []uint64
	segLive      map[uint64]int
	segTotal     map[uint64]int
	segMinSeq    map[uint64]uint64
}

// NewFileStore opens or creates a binary FileStore at dir with default options.
func NewFileStore(dir string) (*FileStore, error) {
	return NewFileStoreWithOptions(dir, FileStoreOptions{
		MaxOfflinePerClient: DefaultMaxOfflinePerClient,
		SegmentBytes:        defaultOfflineSegmentBytes,
		CompactBytes:        defaultCompactWALBytes,
	})
}

// NewFileStoreWithOptions opens or creates a binary FileStore at dir, applying opts before
// replaying state.snap, state.wal, and segmented offline queues.
func NewFileStoreWithOptions(dir string, opts FileStoreOptions) (*FileStore, error) {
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

	segBytes := opts.SegmentBytes
	if segBytes <= 0 {
		segBytes = defaultOfflineSegmentBytes
	}
	compactBytes := opts.CompactBytes
	if compactBytes <= 0 {
		compactBytes = defaultCompactWALBytes
	}
	maxOff := opts.MaxOfflinePerClient
	if maxOff == 0 {
		maxOff = DefaultMaxOfflinePerClient
	}

	fs := &FileStore{
		dir:           dir,
		segmentBytes:  segBytes,
		compactBytes:  compactBytes,
		retained:      make(map[string]*StoredMessage),
		sessions:      make(map[string]*PersistedSession),
		offlineMinSeq: make(map[string]uint64),
		offline:       make(map[string][]offlineRef),
		readSegFiles:  make(map[uint64]*os.File),
		segLive:       make(map[uint64]int),
		segTotal:      make(map[uint64]int),
		segMinSeq:     make(map[uint64]uint64),
		renameFunc:    os.Rename,
	}
	fs.maxOffline.Store(int64(maxOff))
	fs.syncWrites.Store(opts.SyncWrites)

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

func syncDirBestEffort(dir string) {
	df, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = df.Sync()
	_ = df.Close()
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

	// 4. Prune redundant offlineMinSeq entries below minimum surviving segment seq
	f.pruneOfflineMinSeqLocked()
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
	if magic != fileStoreMagic || ver != fileStoreVersion ||
		uint64(payloadLen) != uint64(len(raw)-14) {
		return fmt.Errorf("store: invalid state.snap header: %w", ErrCorruptRecord)
	}
	payload := raw[14:]
	if !verifyFrame(payload, expectedCRC) {
		return fmt.Errorf("store: state.snap checksum mismatch: %w", ErrCorruptRecord)
	}

	r := binReader{data: payload}
	retCnt, ok := r.readCount(33)
	if !ok {
		return ErrCorruptRecord
	}
	for i := 0; i < retCnt; i++ {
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

	sessCnt, ok := r.readCount(33)
	if !ok {
		return ErrCorruptRecord
	}
	for i := 0; i < sessCnt; i++ {
		sess, err := r.readPersistedSession()
		if err != nil {
			return err
		}
		f.sessions[sess.ClientID] = sess
	}

	minCnt, ok := r.readCount(12)
	if !ok {
		return ErrCorruptRecord
	}
	for i := 0; i < minCnt; i++ {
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
		if frameLen <= 0 || frameLen > MaxStoreFrameBytes || pos+8+frameLen > size {
			// Torn tail or oversized corrupt frame; truncate cleanly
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
		delete(f.offlineMinSeq, cid)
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

	seenSeq := make(map[uint64]struct{})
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
		total := 0
		var minSeq uint64

		for pos < size {
			if _, err := sf.ReadAt(hdr[:], pos); err != nil {
				break
			}
			frameLen := int64(binary.BigEndian.Uint32(hdr[0:4]))
			expectedCRC := binary.BigEndian.Uint32(hdr[4:8])
			if frameLen <= 0 || frameLen > MaxStoreFrameBytes || pos+8+frameLen > size {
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
			if minSeq == 0 || seq < minSeq {
				minSeq = seq
			}
			total++

			// Drop orphaned offline queues whose clientID has no persisted session,
			// and deduplicate seqs that may have been copied during sparse compaction before a crash.
			if _, hasSess := f.sessions[cid]; hasSess {
				if seq >= f.offlineMinSeq[cid] {
					if _, dup := seenSeq[seq]; !dup {
						seenSeq[seq] = struct{}{}
						f.offline[cid] = append(f.offline[cid], offlineRef{
							seq:    seq,
							segID:  segID,
							offset: pos,
							length: uint32(8 + frameLen),
						})
						live++
					}
				}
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

		f.segLive[segID] = live
		f.segTotal[segID] = total
		if minSeq > 0 {
			f.segMinSeq[segID] = minSeq
		}

		if isLast {
			f.activeSegID = segID
			f.activeSegOff = pos
			f.activeSegFile = sf
		} else {
			// Close historical segment FD immediately; read-only cache opens lazily on ReadAt.
			_ = sf.Close()
		}
	}

	// Ensure each client's offline queue is in strict monotonic seq order (needed if sparse compaction
	// rewrote older seqs into a higher-numbered segment).
	for cid, q := range f.offline {
		if len(q) > 1 {
			sort.Slice(q, func(i, j int) bool { return q[i].seq < q[j].seq })
			f.offline[cid] = q
		}
	}

	// Prune offlineMinSeq for orphaned clientIDs with no persisted session
	for cid := range f.offlineMinSeq {
		if _, hasSess := f.sessions[cid]; !hasSess {
			delete(f.offlineMinSeq, cid)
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
	if f.activeSegFile != nil {
		if f.segDirty && f.syncWrites.Load() {
			if err := f.activeSegFile.Sync(); err != nil {
				return err
			}
			f.segDirty = false
		}
		_ = f.activeSegFile.Close()
		f.activeSegFile = nil
	}
	sf, err := os.OpenFile(f.segPath(segID), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("store: create offline segment %d: %w", segID, err)
	}
	f.activeSegFile = sf
	f.activeSegID = segID
	f.activeSegOff = 0
	f.segDirty = false
	f.segLive[segID] = 0
	f.segTotal[segID] = 0
	return nil
}

func (f *FileStore) closeReadSegLocked(segID uint64) {
	if sf, ok := f.readSegFiles[segID]; ok {
		if sf != nil {
			_ = sf.Close()
		}
		delete(f.readSegFiles, segID)
		for i, id := range f.readSegOrder {
			if id == segID {
				f.readSegOrder = append(f.readSegOrder[:i], f.readSegOrder[i+1:]...)
				break
			}
		}
	}
}

// getSegFileLocked returns the open handle for segID, using the bounded read-only FD cache
// for historical segments (at most maxOpenReadSegs open at once).
func (f *FileStore) getSegFileLocked(segID uint64) (*os.File, error) {
	if segID == f.activeSegID {
		if f.activeSegFile == nil {
			return nil, ErrCorruptRecord
		}
		return f.activeSegFile, nil
	}
	if sf, ok := f.readSegFiles[segID]; ok && sf != nil {
		// Move to most-recently-used back of slice
		for i, id := range f.readSegOrder {
			if id == segID {
				f.readSegOrder = append(f.readSegOrder[:i], f.readSegOrder[i+1:]...)
				f.readSegOrder = append(f.readSegOrder, segID)
				break
			}
		}
		return sf, nil
	}
	// Evict oldest cached read handle if at capacity
	for len(f.readSegFiles) >= maxOpenReadSegs && len(f.readSegOrder) > 0 {
		oldest := f.readSegOrder[0]
		f.readSegOrder = f.readSegOrder[1:]
		if oldF, ok := f.readSegFiles[oldest]; ok {
			if oldF != nil {
				_ = oldF.Close()
			}
			delete(f.readSegFiles, oldest)
		}
	}
	sf, err := os.OpenFile(f.segPath(segID), os.O_RDONLY, 0o644)
	if err != nil {
		return nil, err
	}
	f.readSegFiles[segID] = sf
	f.readSegOrder = append(f.readSegOrder, segID)
	return sf, nil
}

// appendWALLocked appends a single framed WAL record. Callers MUST update in-memory state
// immediately after a nil return, then invoke maybeStartCompactionLocked().
func (f *FileStore) appendWALLocked(payload []byte) error {
	if f.closed.Load() || f.walFile == nil {
		return errors.New("store: file store closed")
	}
	frame := wrapFrame(payload)
	off := f.walSize
	n, err := f.walFile.WriteAt(frame, off)
	if err != nil || n != len(frame) {
		_ = f.walFile.Truncate(off)
		if err == nil {
			err = io.ErrShortWrite
		}
		return err
	}
	f.walSize += int64(n)
	f.walDirty = true
	f.walWriteGen++
	if f.syncWrites.Load() {
		if err := f.walFile.Sync(); err != nil {
			return err
		}
		f.walDirty = false
	}
	return nil
}

// maybeStartCompactionLocked triggers decoupled background snapshot compaction when WAL
// exceeds compactBytes and we are outside any transient rename backoff window.
func (f *FileStore) maybeStartCompactionLocked() {
	if f.closed.Load() || f.walSize < f.compactBytes {
		return
	}
	if !f.compactNextRetry.IsZero() && time.Now().Before(f.compactNextRetry) {
		return
	}
	if !f.compacting.CompareAndSwap(false, true) {
		return
	}

	// Shallow-copy immutable pointers/values under f.mu so serialization + disk sync happen lock-free.
	retSnap := make(map[string]*StoredMessage, len(f.retained))
	for k, v := range f.retained {
		retSnap[k] = v
	}
	sessSnap := make(map[string]*PersistedSession, len(f.sessions))
	for k, v := range f.sessions {
		sessSnap[k] = v
	}
	minSeqSnap := make(map[string]uint64, len(f.offlineMinSeq))
	for k, v := range f.offlineMinSeq {
		minSeqSnap[k] = v
	}
	snapWALOff := f.walSize

	f.compactWg.Add(1)
	go f.runCompaction(retSnap, sessSnap, minSeqSnap, snapWALOff)
}

func (f *FileStore) runCompaction(
	retSnap map[string]*StoredMessage,
	sessSnap map[string]*PersistedSession,
	minSeqSnap map[string]uint64,
	snapWALOff int64,
) {
	defer f.compactWg.Done()
	defer f.compacting.Store(false)

	var w binWriter
	w.writeUint32(uint32(len(retSnap)))
	for topic, sm := range retSnap {
		w.writeString(topic)
		w.writeStoredMessage(sm)
	}
	w.writeUint32(uint32(len(sessSnap)))
	for _, sess := range sessSnap {
		w.writePersistedSession(sess)
	}
	w.writeUint32(uint32(len(minSeqSnap)))
	for cid, minSeq := range minSeqSnap {
		w.writeString(cid)
		w.writeUint64(minSeq)
	}

	if uint64(len(w.buf)) > math.MaxUint32 {
		f.recordCompactionFailure()
		return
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
		f.recordCompactionFailure()
		return
	}
	if _, err := tf.Write(header); err != nil {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		f.recordCompactionFailure()
		return
	}
	if err := tf.Sync(); err != nil {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		f.recordCompactionFailure()
		return
	}
	if err := tf.Close(); err != nil {
		_ = os.Remove(tmpPath)
		f.recordCompactionFailure()
		return
	}
	if err := f.renameFunc(tmpPath, f.snapPath()); err != nil {
		_ = os.Remove(tmpPath)
		f.recordCompactionFailure()
		return
	}
	syncDirBestEffort(f.dir)

	// Rotate/truncate state.wal while preserving any WAL tail appended after snapWALOff.
	f.mu.Lock()
	f.compactBackoff = 0
	f.compactNextRetry = time.Time{}
	if f.closed.Load() || f.walFile == nil {
		f.mu.Unlock()
		return
	}
	tailLen := f.walSize - snapWALOff
	if tailLen > 0 {
		tail := make([]byte, tailLen)
		if _, err := f.walFile.ReadAt(tail, snapWALOff); err != nil {
			f.mu.Unlock()
			return
		}
		walTmpPath := f.walPath() + ".tmp"
		wfTmp, err := os.OpenFile(walTmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			f.mu.Unlock()
			return
		}
		if n, err := wfTmp.Write(tail); err != nil || int64(n) != tailLen {
			_ = wfTmp.Close()
			_ = os.Remove(walTmpPath)
			f.mu.Unlock()
			return
		}
		if err := wfTmp.Sync(); err != nil {
			_ = wfTmp.Close()
			_ = os.Remove(walTmpPath)
			f.mu.Unlock()
			return
		}
		if err := wfTmp.Close(); err != nil {
			_ = os.Remove(walTmpPath)
			f.mu.Unlock()
			return
		}
		if err := f.walFile.Close(); err != nil {
			_ = os.Remove(walTmpPath)
			f.walFile = nil
			if reopened, rerr := os.OpenFile(f.walPath(), os.O_CREATE|os.O_RDWR, 0o644); rerr == nil {
				f.walFile = reopened
			}
			f.mu.Unlock()
			return
		}
		f.walFile = nil
		if err := f.renameFunc(walTmpPath, f.walPath()); err != nil {
			_ = os.Remove(walTmpPath)
			if reopened, rerr := os.OpenFile(f.walPath(), os.O_CREATE|os.O_RDWR, 0o644); rerr == nil {
				f.walFile = reopened
			}
			f.mu.Unlock()
			return
		}
		syncDirBestEffort(f.dir)
		newWF, err := os.OpenFile(f.walPath(), os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			f.mu.Unlock()
			return
		}
		f.walFile = newWF
		f.walSize = tailLen
		f.walDirty = false
		f.walWriteGen++
		f.mu.Unlock()
		return
	}
	if err := f.walFile.Truncate(0); err != nil {
		f.mu.Unlock()
		return
	}
	f.walSize = 0
	f.walDirty = true
	f.walWriteGen++
	gen := f.walWriteGen
	wf := f.walFile
	f.mu.Unlock()

	// Sync WAL outside f.mu; safe because Close() waits on f.compactWg before closing wf.
	if err := wf.Sync(); err == nil {
		f.mu.Lock()
		if f.walWriteGen == gen {
			f.walDirty = false
		}
		f.mu.Unlock()
	}
}

func (f *FileStore) recordCompactionFailure() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.compactBackoff <= 0 {
		f.compactBackoff = compactInitialBackoff
	} else {
		f.compactBackoff *= 2
		if f.compactBackoff > compactMaxBackoff {
			f.compactBackoff = compactMaxBackoff
		}
	}
	f.compactNextRetry = time.Now().Add(f.compactBackoff)
}

func (f *FileStore) reclaimSegmentLocked(segID uint64) {
	if segID == f.activeSegID {
		return
	}
	if f.segLive[segID] > 0 {
		return
	}
	f.closeReadSegLocked(segID)
	delete(f.segLive, segID)
	delete(f.segTotal, segID)
	delete(f.segMinSeq, segID)
	_ = os.Remove(f.segPath(segID))
	f.pruneOfflineMinSeqLocked()
}

// pruneOfflineMinSeqLocked drops offlineMinSeq entries whose watermark is at or below
// the minimum seq of all surviving segments on disk.
func (f *FileStore) pruneOfflineMinSeqLocked() {
	if len(f.offlineMinSeq) == 0 {
		return
	}
	var minSurviving uint64
	for segID := range f.segLive {
		ms := f.segMinSeq[segID]
		if ms > 0 && (minSurviving == 0 || ms < minSurviving) {
			minSurviving = ms
		}
	}
	if minSurviving == 0 {
		// No records exist in any segment on disk; all watermarks are redundant.
		clear(f.offlineMinSeq)
		return
	}
	for cid, wm := range f.offlineMinSeq {
		if wm <= minSurviving {
			delete(f.offlineMinSeq, cid)
		}
	}
}

// maybeCompactSparseSegmentsLocked rewrites surviving records from sparse closed segments
// (<25% live when >4 closed segments exist) into the active segment and deletes the old files.
func (f *FileStore) maybeCompactSparseSegmentsLocked() {
	closedCount := 0
	var candidates []uint64
	for segID, live := range f.segLive {
		if segID == f.activeSegID {
			continue
		}
		closedCount++
		total := f.segTotal[segID]
		if live > 0 && total > 0 && live*4 < total {
			candidates = append(candidates, segID)
		}
	}
	if closedCount <= sparseCompactMinClosed || len(candidates) == 0 {
		return
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i] < candidates[j] })

	for _, oldSegID := range candidates {
		if closedCount <= sparseCompactMinClosed {
			break
		}
		if f.compactOneSparseSegmentLocked(oldSegID) {
			closedCount--
		}
	}
}

type sparseReloc struct {
	cid    string
	idx    int
	oldRef offlineRef
	newRef offlineRef
}

func (f *FileStore) compactOneSparseSegmentLocked(oldSegID uint64) bool {
	if oldSegID == f.activeSegID {
		return false
	}
	oldSF, err := f.getSegFileLocked(oldSegID)
	if err != nil {
		return false
	}

	var relocs []sparseReloc
	for cid, q := range f.offline {
		for idx, ref := range q {
			if ref.segID == oldSegID {
				relocs = append(relocs, sparseReloc{
					cid:    cid,
					idx:    idx,
					oldRef: ref,
				})
			}
		}
	}
	if len(relocs) == 0 {
		f.segLive[oldSegID] = 0
		f.reclaimSegmentLocked(oldSegID)
		return true
	}
	sort.Slice(relocs, func(i, j int) bool { return relocs[i].oldRef.seq < relocs[j].oldRef.seq })

	// Read and verify all surviving raw frames from oldSegID before mutating active segment.
	frames := make([][]byte, len(relocs))
	for i, rel := range relocs {
		if rel.oldRef.length < 8 || rel.oldRef.length-8 > MaxStoreFrameBytes {
			return false
		}
		buf := make([]byte, rel.oldRef.length)
		if _, err := oldSF.ReadAt(buf, rel.oldRef.offset); err != nil {
			return false
		}
		frameLen := binary.BigEndian.Uint32(buf[0:4])
		expectedCRC := binary.BigEndian.Uint32(buf[4:8])
		if int(frameLen) != len(buf)-8 || !verifyFrame(buf[8:], expectedCRC) {
			return false
		}
		frames[i] = buf
	}

	// Append verified frames into active segment (preserving exact monotonic seq).
	writtenSegs := make(map[uint64]bool)
	reclaimUncommitted := func() {
		for segID := range writtenSegs {
			f.reclaimSegmentLocked(segID)
		}
	}
	for i, frame := range frames {
		if f.activeSegOff > 0 && f.activeSegOff+int64(len(frame)) > f.segmentBytes {
			prevID := f.activeSegID
			if err := f.openNewSegmentLocked(prevID + 1); err != nil {
				reclaimUncommitted()
				return false
			}
			// Do not reclaim prevID if it already holds relocated frames from this compaction
			// whose segLive refcounts have not been committed yet.
			if !writtenSegs[prevID] {
				f.reclaimSegmentLocked(prevID)
			}
		}
		off := f.activeSegOff
		n, err := f.activeSegFile.WriteAt(frame, off)
		if err != nil || n != len(frame) {
			_ = f.activeSegFile.Truncate(off)
			reclaimUncommitted()
			return false
		}
		f.activeSegOff += int64(n)
		f.segDirty = true
		writtenSegs[f.activeSegID] = true
		relocs[i].newRef = offlineRef{
			seq:    relocs[i].oldRef.seq,
			segID:  f.activeSegID,
			offset: off,
			length: uint32(n),
		}
	}

	if f.syncWrites.Load() && f.activeSegFile != nil {
		if err := f.activeSegFile.Sync(); err != nil {
			reclaimUncommitted()
			return false
		}
		f.segDirty = false
	}

	// Commit updated offsets & refcounts in memory, then remove old sparse segment.
	for _, rel := range relocs {
		f.offline[rel.cid][rel.idx] = rel.newRef
		f.segLive[rel.newRef.segID]++
		f.segTotal[rel.newRef.segID]++
		if curMin := f.segMinSeq[rel.newRef.segID]; curMin == 0 || rel.newRef.seq < curMin {
			f.segMinSeq[rel.newRef.segID] = rel.newRef.seq
		}
	}
	f.segLive[oldSegID] = 0
	f.reclaimSegmentLocked(oldSegID)
	return true
}

func (f *FileStore) readOfflineRefLocked(ref offlineRef) (*StoredMessage, error) {
	if ref.length < 8 || ref.length-8 > MaxStoreFrameBytes {
		return nil, ErrCorruptRecord
	}
	sf, err := f.getSegFileLocked(ref.segID)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, ref.length)
	if _, err := sf.ReadAt(buf, ref.offset); err != nil {
		return nil, err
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
	sm := toStoredMessage(msg, time.Now())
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
	f.maybeStartCompactionLocked()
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
		f.deleteRetainedIfMatch(topic, sm)
		return nil, nil
	}
	return pkt, nil
}

func (f *FileStore) deleteRetainedIfMatch(topic string, expected *StoredMessage) {
	var w binWriter
	w.writeByte(walOpDelRetained)
	w.writeString(topic)

	f.mu.Lock()
	defer f.mu.Unlock()
	if curr, exists := f.retained[topic]; !exists || curr != expected {
		return
	}
	if err := f.appendWALLocked(w.buf); err != nil {
		return
	}
	delete(f.retained, topic)
	f.maybeStartCompactionLocked()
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
	f.maybeStartCompactionLocked()
	return nil
}

// GetAllRetained returns all non-expired retained messages.
func (f *FileStore) GetAllRetained() ([]*protocol.PublishPacket, error) {
	entries, err := f.GetAllRetainedEntries()
	if err != nil {
		return nil, err
	}
	res := make([]*protocol.PublishPacket, len(entries))
	for i, e := range entries {
		res[i] = e.Packet
	}
	return res, nil
}

// GetAllRetainedEntries returns all non-expired retained messages along with their SavedAt timestamps.
func (f *FileStore) GetAllRetainedEntries() ([]RetainedEntry, error) {
	now := time.Now().Unix()
	f.mu.RLock()
	res := make([]RetainedEntry, 0, len(f.retained))
	var expiredTopics []string
	var expiredPtrs []*StoredMessage
	for topic, sm := range f.retained {
		if pkt, valid := FilterAndDecrementExpiry(sm, now); valid {
			res = append(res, RetainedEntry{
				Packet:  pkt,
				SavedAt: sm.savedAtTime(),
			})
		} else {
			expiredTopics = append(expiredTopics, topic)
			expiredPtrs = append(expiredPtrs, sm)
		}
	}
	f.mu.RUnlock()

	if len(expiredTopics) > 0 {
		f.mu.Lock()
		deletedAny := false
		for i, topic := range expiredTopics {
			curr, exists := f.retained[topic]
			if !exists || curr != expiredPtrs[i] {
				continue
			}
			var w binWriter
			w.writeByte(walOpDelRetained)
			w.writeString(topic)
			if err := f.appendWALLocked(w.buf); err != nil {
				break
			}
			delete(f.retained, topic)
			deletedAny = true
		}
		if deletedAny {
			f.maybeStartCompactionLocked()
		}
		f.mu.Unlock()
	}
	return res, nil
}

// StoreOffline appends an offline message for clientID to the active binary segment file.
// If MaxOfflinePerClient is reached, the oldest queued entries for clientID are evicted
// using strict WAL-before-delete ordering.
func (f *FileStore) StoreOffline(clientID string, msg *protocol.PublishPacket) error {
	if msg == nil {
		return nil
	}
	sm := toStoredMessage(msg, time.Now())

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed.Load() {
		return errors.New("store: file store closed")
	}

	seq := f.nextSeq + 1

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
		f.maybeCompactSparseSegmentsLocked()
	}

	sf := f.activeSegFile
	off := f.activeSegOff
	n, err := sf.WriteAt(frame, off)
	if err != nil || n != len(frame) {
		_ = sf.Truncate(off)
		if err == nil {
			err = io.ErrShortWrite
		}
		return err
	}
	f.nextSeq = seq
	f.activeSegOff += int64(n)
	f.segDirty = true
	if f.syncWrites.Load() {
		if err := sf.Sync(); err != nil {
			return err
		}
		f.segDirty = false
	}

	f.segLive[f.activeSegID]++
	f.segTotal[f.activeSegID]++
	if curMin := f.segMinSeq[f.activeSegID]; curMin == 0 || seq < curMin {
		f.segMinSeq[f.activeSegID] = seq
	}

	q := append(f.offline[clientID], offlineRef{
		seq:    seq,
		segID:  f.activeSegID,
		offset: off,
		length: uint32(n),
	})

	if maxCap := int(f.maxOffline.Load()); maxCap > 0 && len(q) > maxCap {
		drop := len(q) - maxCap
		lastDroppedSeq := q[drop-1].seq
		// Strict WAL-before-delete ordering: persist watermark BEFORE decrementing refcounts / unlinking segments.
		if lastDroppedSeq+1 > f.offlineMinSeq[clientID] {
			var aw binWriter
			aw.writeByte(walOpAdvanceOffline)
			aw.writeString(clientID)
			aw.writeUint64(lastDroppedSeq + 1)
			if err := f.appendWALLocked(aw.buf); err != nil {
				f.offline[clientID] = q
				return err
			}
			f.offlineMinSeq[clientID] = lastDroppedSeq + 1
		}
		for i := 0; i < drop; i++ {
			ref := q[i]
			f.segLive[ref.segID]--
			f.reclaimSegmentLocked(ref.segID)
		}
		copy(q, q[drop:])
		q = q[:len(q)-drop]
		f.offline[clientID] = q
		f.maybeCompactSparseSegmentsLocked()
		f.maybeStartCompactionLocked()
		return nil
	}

	f.offline[clientID] = q
	return nil
}

// FetchOffline pops and returns all non-expired offline messages for clientID.
func (f *FileStore) FetchOffline(clientID string) ([]*protocol.PublishPacket, error) {
	msgs, _, err := f.fetchOffline(clientID, 0, true)
	return msgs, err
}

// FetchOfflineBatch pops up to limit non-expired offline messages for clientID,
// advancing the client's durable watermark (WAL-before-delete) and reclaiming emptied segment files.
// When limit <= 0, no messages are popped and hasMore reports whether any messages are queued.
func (f *FileStore) FetchOfflineBatch(clientID string, limit int) ([]*protocol.PublishPacket, bool, error) {
	if limit <= 0 {
		f.mu.RLock()
		if f.closed.Load() {
			f.mu.RUnlock()
			return nil, false, errors.New("store: file store closed")
		}
		hasMore := len(f.offline[clientID]) > 0
		f.mu.RUnlock()
		return nil, hasMore, nil
	}
	return f.fetchOffline(clientID, limit, false)
}

func (f *FileStore) fetchOffline(clientID string, limit int, popAll bool) ([]*protocol.PublishPacket, bool, error) {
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
	if !popAll && limit < capHint {
		capHint = limit
	}
	res := make([]*protocol.PublishPacket, 0, capHint)
	consumed := 0
	var lastConsumedSeq uint64

	// Phase 1: read messages without mutating refcounts or unlinking segments yet.
	for consumed < len(q) && (popAll || len(res) < limit) {
		ref := q[consumed]
		consumed++
		lastConsumedSeq = ref.seq

		sm, err := f.readOfflineRefLocked(ref)
		if err != nil {
			continue
		}
		if pkt, valid := FilterAndDecrementExpiry(sm, now); valid {
			res = append(res, pkt)
		}
	}

	// Phase 2: strict WAL-before-delete ordering.
	if lastConsumedSeq+1 > f.offlineMinSeq[clientID] {
		var aw binWriter
		aw.writeByte(walOpAdvanceOffline)
		aw.writeString(clientID)
		aw.writeUint64(lastConsumedSeq + 1)
		if err := f.appendWALLocked(aw.buf); err != nil {
			return nil, len(q) > 0, err
		}
		f.offlineMinSeq[clientID] = lastConsumedSeq + 1
	}

	// Phase 3: WAL persisted; now safely update in-memory queue, refcounts, and unlink emptied segments.
	for i := 0; i < consumed; i++ {
		ref := q[i]
		f.segLive[ref.segID]--
		f.reclaimSegmentLocked(ref.segID)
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

	f.maybeCompactSparseSegmentsLocked()
	f.maybeStartCompactionLocked()
	return res, hasMore, nil
}

// ClearOffline deletes all queued offline messages for clientID using WAL-before-delete ordering.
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
	lastSeq := q[len(q)-1].seq

	if lastSeq+1 > f.offlineMinSeq[clientID] {
		var aw binWriter
		aw.writeByte(walOpAdvanceOffline)
		aw.writeString(clientID)
		aw.writeUint64(lastSeq + 1)
		if err := f.appendWALLocked(aw.buf); err != nil {
			return err
		}
		f.offlineMinSeq[clientID] = lastSeq + 1
	}

	for _, ref := range q {
		f.segLive[ref.segID]--
		f.reclaimSegmentLocked(ref.segID)
	}
	delete(f.offline, clientID)
	f.maybeCompactSparseSegmentsLocked()
	f.maybeStartCompactionLocked()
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
	f.maybeStartCompactionLocked()
	return nil
}

// DeleteSession removes the persisted session for clientID and prunes its offlineMinSeq entry.
func (f *FileStore) DeleteSession(clientID string) error {
	var w binWriter
	w.writeByte(walOpDelSession)
	w.writeString(clientID)

	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.sessions[clientID]; !ok {
		delete(f.offlineMinSeq, clientID)
		return nil
	}
	if err := f.appendWALLocked(w.buf); err != nil {
		return err
	}
	delete(f.sessions, clientID)
	delete(f.offlineMinSeq, clientID)
	f.maybeStartCompactionLocked()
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

// Close waits for any in-flight compaction, syncs dirty WAL and active segment files,
// and closes all open file handles. Safe to call multiple times.
func (f *FileStore) Close() error {
	f.closeOnce.Do(func() {
		// Mark closed under f.mu so no new background compactions can start.
		f.mu.Lock()
		f.closed.Store(true)
		f.mu.Unlock()

		// Wait for any in-flight background compaction to finish before closing FDs.
		f.compactWg.Wait()

		f.mu.Lock()
		defer f.mu.Unlock()

		var firstErr error
		if f.walFile != nil {
			if f.walDirty {
				if err := f.walFile.Sync(); err != nil && firstErr == nil {
					firstErr = err
				}
				f.walDirty = false
			}
			if err := f.walFile.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			f.walFile = nil
		}
		if f.activeSegFile != nil {
			if f.segDirty {
				if err := f.activeSegFile.Sync(); err != nil && firstErr == nil {
					firstErr = err
				}
				f.segDirty = false
			}
			if err := f.activeSegFile.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			f.activeSegFile = nil
		}
		for id, sf := range f.readSegFiles {
			if sf != nil {
				if err := sf.Close(); err != nil && firstErr == nil {
					firstErr = err
				}
			}
			delete(f.readSegFiles, id)
		}
		f.readSegOrder = nil
		f.closeErr = firstErr
	})
	return f.closeErr
}
