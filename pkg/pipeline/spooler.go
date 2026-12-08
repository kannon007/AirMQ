package pipeline

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	defaultMaxSegmentSize = 16 * 1024 * 1024       // 16MB per segment file
	defaultMaxDiskQuota   = 5 * 1024 * 1024 * 1024 // 5GB max bounded disk quota
)

type SpoolMeta struct {
	WriteSeq     uint64           `json:"write_seq"`
	WriteOffset  int64            `json:"write_offset"`
	ReadSeq      uint64           `json:"read_seq"`
	ReadOffset   int64            `json:"read_offset"`
	PendingCount int64            `json:"pending_count"`
	SegCounts    map[uint64]int64 `json:"seg_counts,omitempty"`
}

// SpoolBatchAck represents the read cursor advancement produced by PeekBatch
// that must be passed to CommitBatch only after downstream delivery succeeds
// (or AbortBatch if delivery fails).
type SpoolBatchAck struct {
	startSegID      uint64
	startOffset     int64
	endSegID        uint64
	endOffset       int64
	drainedSegs     []uint64
	segConsumed     map[uint64]int64
	truncatedActive bool
	valid           bool
}

// DiskSpooler provides strictly-batched, append-only segmented disk spooling
// with two-phase PeekBatch/CommitBatch draining and O(1) in-memory disk usage tracking.
type DiskSpooler struct {
	mu             sync.Mutex
	dir            string
	maxSegmentSize int64
	maxDiskQuota   int64

	writeSegID uint64
	writeFile  *os.File
	writeBytes int64

	readSegID uint64
	readFile  *os.File
	readBytes int64
	inFlight  bool

	segCounts    map[uint64]int64
	segSizes     map[uint64]int64
	pendingCount atomic.Int64
	diskBytes    atomic.Int64
}

// NewDiskSpooler initializes or recovers a bounded disk spool directory.
func NewDiskSpooler(dir string, maxSegmentSize, maxDiskQuota int64) (*DiskSpooler, error) {
	if maxSegmentSize <= 0 {
		maxSegmentSize = defaultMaxSegmentSize
	}
	if maxDiskQuota <= 0 {
		maxDiskQuota = defaultMaxDiskQuota
	}

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create spool dir: %w", err)
	}

	sp := &DiskSpooler{
		dir:            dir,
		maxSegmentSize: maxSegmentSize,
		maxDiskQuota:   maxDiskQuota,
		segCounts:      make(map[uint64]int64),
		segSizes:       make(map[uint64]int64),
	}

	if err := sp.recover(); err != nil {
		return nil, err
	}

	return sp, nil
}

func (s *DiskSpooler) metaPath() string {
	return filepath.Join(s.dir, "spool.meta")
}

func (s *DiskSpooler) segPath(id uint64) string {
	return filepath.Join(s.dir, fmt.Sprintf("spool_%010d.seg", id))
}

func (s *DiskSpooler) scanExistingSegmentIDs() ([]uint64, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	var ids []uint64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasPrefix(name, "spool_") || !strings.HasSuffix(name, ".seg") {
			continue
		}
		numStr := strings.TrimSuffix(strings.TrimPrefix(name, "spool_"), ".seg")
		id, err := strconv.ParseUint(numStr, 10, 64)
		if err != nil || id == 0 {
			continue
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

// reconstructFromSegments rebuilds SpoolMeta by scanning spool_*.seg files when
// spool.meta is missing or corrupt, ensuring spooled records are never abandoned.
func (s *DiskSpooler) reconstructFromSegments() (SpoolMeta, bool, error) {
	ids, err := s.scanExistingSegmentIDs()
	if err != nil || len(ids) == 0 {
		return SpoolMeta{WriteSeq: 1, ReadSeq: 1}, false, err
	}

	meta := SpoolMeta{
		ReadSeq:   ids[0],
		ReadOffset: 0,
		WriteSeq:  ids[len(ids)-1],
		SegCounts: make(map[uint64]int64, len(ids)),
	}

	var totalPending int64
	for idx, id := range ids {
		isLast := idx == len(ids)-1
		mode := os.O_RDONLY
		if isLast {
			mode = os.O_RDWR
		}
		f, err := os.OpenFile(s.segPath(id), mode, 0644)
		if err != nil {
			continue
		}
		var validBytes int64
		var count int64
		for {
			_, n, err := DecodeRecord(f)
			if err != nil {
				if errors.Is(err, ErrCorruptRecord) && n > 0 {
					validBytes += int64(n)
					_, _ = f.Seek(validBytes, io.SeekStart)
					continue
				}
				break
			}
			validBytes += int64(n)
			count++
		}
		if isLast {
			if stat, err := f.Stat(); err == nil && stat.Size() > validBytes {
				_ = f.Truncate(validBytes)
			}
			meta.WriteOffset = validBytes
		}
		_ = f.Close()
		if count > 0 {
			meta.SegCounts[id] = count
			totalPending += count
		}
	}
	meta.PendingCount = totalPending
	return meta, true, nil
}

func (s *DiskSpooler) recover() error {
	metaFile := s.metaPath()
	meta := SpoolMeta{
		WriteSeq: 1,
		ReadSeq:  1,
	}

	metaValid := false
	if data, err := os.ReadFile(metaFile); err == nil {
		if err := json.Unmarshal(data, &meta); err == nil && meta.WriteSeq > 0 {
			metaValid = true
		}
	}

	reconstructed := false
	if !metaValid {
		var err error
		meta, reconstructed, err = s.reconstructFromSegments()
		if err != nil {
			return fmt.Errorf("failed to reconstruct spool segments: %w", err)
		}
	}

	if meta.WriteSeq == 0 {
		meta.WriteSeq = 1
	}
	if meta.ReadSeq == 0 {
		meta.ReadSeq = 1
	}
	if meta.ReadSeq > meta.WriteSeq {
		meta.ReadSeq = meta.WriteSeq
		meta.ReadOffset = 0
	}
	if meta.WriteOffset < 0 {
		meta.WriteOffset = 0
	}
	if meta.ReadOffset < 0 {
		meta.ReadOffset = 0
	}

	s.writeSegID = meta.WriteSeq
	s.writeBytes = meta.WriteOffset
	s.readSegID = meta.ReadSeq
	s.readBytes = meta.ReadOffset
	if meta.PendingCount > 0 {
		s.pendingCount.Store(meta.PendingCount)
	}
	s.segCounts = make(map[uint64]int64, len(meta.SegCounts))
	for k, v := range meta.SegCounts {
		if k >= s.readSegID && k <= s.writeSegID && v > 0 {
			s.segCounts[k] = v
		}
	}
	if len(s.segCounts) == 0 && s.pendingCount.Load() > 0 && s.readSegID == s.writeSegID {
		s.segCounts[s.writeSegID] = s.pendingCount.Load()
	}
	if s.readSegID == s.writeSegID && s.readBytes >= s.writeBytes {
		s.pendingCount.Store(0)
		clear(s.segCounts)
	}

	// Open or create active write segment WITHOUT zero-preallocation.
	wPath := s.segPath(s.writeSegID)
	f, err := os.OpenFile(wPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return fmt.Errorf("failed to open write segment %s: %w", wPath, err)
	}
	if stat, err := f.Stat(); err == nil && stat.Size() > s.writeBytes {
		// Trim any trailing garbage beyond committed writeBytes
		_ = f.Truncate(s.writeBytes)
	}
	s.writeFile = f

	// Compute initial in-memory disk usage once during recovery.
	var totalBytes int64
	for id := s.readSegID; id <= s.writeSegID; id++ {
		if info, err := os.Stat(s.segPath(id)); err == nil {
			sz := info.Size()
			s.segSizes[id] = sz
			totalBytes += sz
		}
	}
	s.diskBytes.Store(totalBytes)

	// Open active read segment if present
	rPath := s.segPath(s.readSegID)
	if rf, err := os.OpenFile(rPath, os.O_RDONLY, 0644); err == nil {
		_, _ = rf.Seek(s.readBytes, io.SeekStart)
		s.readFile = rf
	}

	if reconstructed {
		s.saveMeta()
	}

	return nil
}

func (s *DiskSpooler) saveMeta() {
	pending := s.pendingCount.Load()
	if pending < 0 {
		pending = 0
	}
	segCountsCopy := make(map[uint64]int64, len(s.segCounts))
	for k, v := range s.segCounts {
		if v > 0 {
			segCountsCopy[k] = v
		}
	}
	meta := SpoolMeta{
		WriteSeq:     s.writeSegID,
		WriteOffset:  s.writeBytes,
		ReadSeq:      s.readSegID,
		ReadOffset:   s.readBytes,
		PendingCount: pending,
		SegCounts:    segCountsCopy,
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return
	}
	tmp, err := os.CreateTemp(s.dir, "spool.meta.tmp.*")
	if err != nil {
		return
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return
	}
	if err := os.Rename(tmpPath, s.metaPath()); err != nil {
		_ = os.Remove(tmpPath)
	}
}

func (s *DiskSpooler) hasPendingLocked() bool {
	if s.readSegID < s.writeSegID {
		return true
	}
	if s.readSegID == s.writeSegID {
		return s.readBytes < s.writeBytes
	}
	return false
}

// DiskUsage returns the in-memory tracked bytes occupied by pending segments (0 when empty).
func (s *DiskSpooler) DiskUsage() int64 {
	s.mu.Lock()
	has := s.hasPendingLocked()
	s.mu.Unlock()
	if !has {
		return 0
	}
	if v := s.diskBytes.Load(); v > 0 {
		return v
	}
	return 0
}

// enforceQuota checks in-memory diskBytes against maxDiskQuota and prunes oldest unread segments.
func (s *DiskSpooler) enforceQuota() {
	for s.readSegID < s.writeSegID && s.diskBytes.Load() > s.maxDiskQuota {
		oldID := s.readSegID
		oldPath := s.segPath(oldID)
		if s.readFile != nil {
			_ = s.readFile.Close()
			s.readFile = nil
		}
		_ = os.Remove(oldPath)
		if sz, ok := s.segSizes[oldID]; ok {
			if s.diskBytes.Add(-sz) < 0 {
				s.diskBytes.Store(0)
			}
			delete(s.segSizes, oldID)
		}
		if cnt, ok := s.segCounts[oldID]; ok {
			if cnt > 0 && s.pendingCount.Add(-cnt) < 0 {
				s.pendingCount.Store(0)
			}
			delete(s.segCounts, oldID)
		}
		s.readSegID++
		s.readBytes = 0
		s.saveMeta()
	}
}

func (s *DiskSpooler) rotateSegmentLocked() error {
	if s.writeFile != nil {
		_ = s.writeFile.Sync()
		_ = s.writeFile.Close()
		s.writeFile = nil
	}

	s.writeSegID++
	wPath := s.segPath(s.writeSegID)
	f, err := os.OpenFile(wPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return fmt.Errorf("failed to create new segment %s: %w", wPath, err)
	}
	s.writeFile = f
	s.writeBytes = 0
	s.segSizes[s.writeSegID] = 0
	s.saveMeta()
	return nil
}

// AppendBatch writes an entire batch of records in ONE single file.WriteAt system call.
// Strictly forbids single-record writes to protect disk IOPS and OS PageCache.
func (s *DiskSpooler) AppendBatch(records []*Record) error {
	if len(records) == 0 {
		return nil
	}

	// 1. Pack entire batch into a contiguous pre-allocated byte buffer before taking s.mu
	bufPtr := acquireBuffer()
	defer releaseBuffer(bufPtr)

	for _, rec := range records {
		var err error
		*bufPtr, err = rec.Encode(*bufPtr)
		if err != nil {
			return err
		}
	}

	batchBytes := int64(len(*bufPtr))

	s.mu.Lock()
	defer s.mu.Unlock()

	s.enforceQuota()

	// 2. Rotate segment if current non-empty segment would exceed maxSegmentSize.
	// A single batch larger than maxSegmentSize is allowed into an empty segment before rotating.
	if s.writeBytes > 0 && s.writeBytes+batchBytes > s.maxSegmentSize {
		if err := s.rotateSegmentLocked(); err != nil {
			return err
		}
		s.enforceQuota()
	}

	if s.writeFile == nil {
		wPath := s.segPath(s.writeSegID)
		f, err := os.OpenFile(wPath, os.O_CREATE|os.O_RDWR, 0644)
		if err != nil {
			return err
		}
		s.writeFile = f
	}

	// 3. Write contiguous block in single syscall to OS PageCache
	off := s.writeBytes
	n, err := s.writeFile.WriteAt(*bufPtr, off)
	if err != nil || n != len(*bufPtr) {
		_ = s.writeFile.Truncate(off)
		if err == nil {
			err = io.ErrShortWrite
		}
		return err
	}
	s.writeBytes += int64(n)
	s.segSizes[s.writeSegID] = s.writeBytes
	s.diskBytes.Add(int64(n))
	s.segCounts[s.writeSegID] += int64(len(records))
	s.pendingCount.Add(int64(len(records)))
	s.saveMeta()

	return nil
}

// PeekBatch non-destructively reads up to maxRecords from the spool without advancing
// committed offsets or deleting segments. Callers MUST invoke CommitBatch(ack) after
// downstream delivery succeeds, or AbortBatch(ack) on failure.
// Returns (nil, zeroAck, nil) if no records are pending or another batch is already in-flight.
func (s *DiskSpooler) PeekBatch(maxRecords int) ([]*Record, SpoolBatchAck, error) {
	if maxRecords <= 0 {
		return nil, SpoolBatchAck{}, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.inFlight || !s.hasPendingLocked() {
		return nil, SpoolBatchAck{}, nil
	}

	if s.readFile == nil {
		rf, err := os.OpenFile(s.segPath(s.readSegID), os.O_RDONLY, 0644)
		if err != nil {
			return nil, SpoolBatchAck{}, nil
		}
		s.readFile = rf
	}

	curSegID := s.readSegID
	curOff := s.readBytes
	curFile := s.readFile
	var tempFiles []*os.File
	defer func() {
		for _, tf := range tempFiles {
			_ = tf.Close()
		}
		if s.readFile != nil {
			_, _ = s.readFile.Seek(s.readBytes, io.SeekStart)
		}
	}()

	if _, err := curFile.Seek(curOff, io.SeekStart); err != nil {
		return nil, SpoolBatchAck{}, err
	}

	ack := SpoolBatchAck{
		startSegID:  s.readSegID,
		startOffset: s.readBytes,
		segConsumed: make(map[uint64]int64, 2),
	}
	records := make([]*Record, 0, maxRecords)

	for len(records) < maxRecords {
		if curSegID == s.writeSegID && curOff >= s.writeBytes {
			break
		}

		rec, bytesRead, err := DecodeRecord(curFile)
		if err != nil {
			if errors.Is(err, ErrCorruptRecord) && bytesRead > 0 {
				curOff += int64(bytesRead)
				if curSegID == s.writeSegID && curOff > s.writeBytes {
					curOff = s.writeBytes
				}
				_, _ = curFile.Seek(curOff, io.SeekStart)
				ack.segConsumed[curSegID]++
				ack.valid = true
				continue
			}

			// Rewind cursor on error
			_, _ = curFile.Seek(curOff, io.SeekStart)

			if curSegID < s.writeSegID {
				// Reached end of closed segment; peek into next segment without deleting curSegID yet.
				ack.drainedSegs = append(ack.drainedSegs, curSegID)
				ack.valid = true
				curSegID++
				curOff = 0
				if curSegID > s.writeSegID {
					break
				}
				nextF, openErr := os.OpenFile(s.segPath(curSegID), os.O_RDONLY, 0644)
				if openErr != nil {
					break
				}
				tempFiles = append(tempFiles, nextF)
				curFile = nextF
				continue
			}

			// Active segment corrupt tail / zero-tail / unexpected EOF
			if curSegID == s.writeSegID && curOff < s.writeBytes {
				ack.truncatedActive = true
				ack.valid = true
			}
			break
		}

		curOff += int64(bytesRead)
		records = append(records, rec)
		ack.segConsumed[curSegID]++
		ack.valid = true
	}

	ack.endSegID = curSegID
	ack.endOffset = curOff

	if len(records) == 0 {
		// Only corrupt/empty bytes were encountered; apply cursor cleanup immediately.
		if ack.valid {
			s.commitBatchLocked(ack)
		}
		return nil, SpoolBatchAck{}, nil
	}

	s.inFlight = true
	return records, ack, nil
}

// CommitBatch advances read cursors, unlinks fully drained segments, and persists spool.meta
// after downstream sink delivery succeeds.
func (s *DiskSpooler) CommitBatch(ack SpoolBatchAck) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inFlight = false
	if !ack.valid {
		return nil
	}
	s.commitBatchLocked(ack)
	return nil
}

// AbortBatch releases the in-flight lease without advancing cursors or deleting segments,
// allowing the unacknowledged batch to be re-peeked on the next drain cycle.
func (s *DiskSpooler) AbortBatch(ack SpoolBatchAck) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inFlight = false
	if s.readFile != nil {
		_, _ = s.readFile.Seek(s.readBytes, io.SeekStart)
	}
}

func (s *DiskSpooler) commitBatchLocked(ack SpoolBatchAck) {
	// If quota pruning already advanced readSegID past ack.endSegID, nothing left to commit.
	if s.readSegID > ack.endSegID {
		return
	}

	// 1. Delete closed segments that were completely drained during PeekBatch.
	for _, segID := range ack.drainedSegs {
		if segID < s.readSegID || segID >= s.writeSegID {
			continue
		}
		if s.readFile != nil && segID == s.readSegID {
			_ = s.readFile.Close()
			s.readFile = nil
		}
		_ = os.Remove(s.segPath(segID))
		if sz, ok := s.segSizes[segID]; ok {
			if s.diskBytes.Add(-sz) < 0 {
				s.diskBytes.Store(0)
			}
			delete(s.segSizes, segID)
		}
		if cnt, ok := s.segCounts[segID]; ok {
			if cnt > 0 && s.pendingCount.Add(-cnt) < 0 {
				s.pendingCount.Store(0)
			}
			delete(s.segCounts, segID)
		}
	}

	// 2. Advance read cursor to (ack.endSegID, ack.endOffset).
	if ack.endSegID != s.readSegID {
		if s.readFile != nil {
			_ = s.readFile.Close()
			s.readFile = nil
		}
		s.readSegID = ack.endSegID
		s.readBytes = ack.endOffset
		if s.readSegID <= s.writeSegID {
			if rf, err := os.OpenFile(s.segPath(s.readSegID), os.O_RDONLY, 0644); err == nil {
				_, _ = rf.Seek(s.readBytes, io.SeekStart)
				s.readFile = rf
			}
		}
	} else if ack.endOffset > s.readBytes {
		s.readBytes = ack.endOffset
		if s.readFile != nil {
			_, _ = s.readFile.Seek(s.readBytes, io.SeekStart)
		}
	}

	// 3. Subtract consumed record count for the active end segment (drained segments already zeroed).
	if consumed := ack.segConsumed[ack.endSegID]; consumed > 0 {
		if cnt, ok := s.segCounts[ack.endSegID]; ok {
			if consumed >= cnt {
				if s.pendingCount.Add(-cnt) < 0 {
					s.pendingCount.Store(0)
				}
				delete(s.segCounts, ack.endSegID)
			} else {
				s.segCounts[ack.endSegID] = cnt - consumed
				if s.pendingCount.Add(-consumed) < 0 {
					s.pendingCount.Store(0)
				}
			}
		} else if s.pendingCount.Add(-consumed) < 0 {
			s.pendingCount.Store(0)
		}
	}

	// 4. Truncate corrupt active tail if encountered during PeekBatch.
	if ack.truncatedActive && s.readSegID == s.writeSegID && s.readBytes < s.writeBytes {
		diff := s.writeBytes - s.readBytes
		s.writeBytes = s.readBytes
		if s.writeFile != nil {
			_ = s.writeFile.Truncate(s.writeBytes)
		}
		s.segSizes[s.writeSegID] = s.writeBytes
		if s.diskBytes.Add(-diff) < 0 {
			s.diskBytes.Store(0)
		}
		s.pendingCount.Store(0)
		clear(s.segCounts)
	}

	if s.readSegID == s.writeSegID && s.readBytes >= s.writeBytes {
		s.pendingCount.Store(0)
		clear(s.segCounts)
	}

	s.saveMeta()
}

// HasPending returns true if unconsumed records exist on disk.
func (s *DiskSpooler) HasPending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hasPendingLocked()
}

// PendingCount returns estimated unconsumed records on disk.
func (s *DiskSpooler) PendingCount() int64 {
	val := s.pendingCount.Load()
	if val < 0 {
		return 0
	}
	return val
}

// Sync forces OS PageCache flush to physical disk (deferred fsync).
func (s *DiskSpooler) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeFile != nil {
		return s.writeFile.Sync()
	}
	return nil
}

// Close gracefully records metadata and closes file handles.
func (s *DiskSpooler) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.writeFile != nil {
		_ = s.writeFile.Sync()
		_ = s.writeFile.Close()
		s.writeFile = nil
	}
	if s.readFile != nil {
		_ = s.readFile.Close()
		s.readFile = nil
	}
	s.saveMeta()
	return nil
}
