package pipeline

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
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

// DiskSpooler provides pre-allocated, strictly-batched, append-only segmented disk spooling.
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

	segCounts    map[uint64]int64
	pendingCount atomic.Int64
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

func (s *DiskSpooler) recover() error {
	metaFile := s.metaPath()
	meta := SpoolMeta{
		WriteSeq: 1,
		ReadSeq:  1,
	}

	if data, err := os.ReadFile(metaFile); err == nil {
		_ = json.Unmarshal(data, &meta)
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

	// Open or create active write segment
	wPath := s.segPath(s.writeSegID)
	f, err := os.OpenFile(wPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return fmt.Errorf("failed to open write segment %s: %w", wPath, err)
	}
	if stat, err := f.Stat(); err == nil && stat.Size() < s.maxSegmentSize {
		// Pre-allocate to eliminate filesystem metadata lock contention during writes
		_ = f.Truncate(s.maxSegmentSize)
	}
	s.writeFile = f

	// Open active read segment if present
	rPath := s.segPath(s.readSegID)
	if rf, err := os.OpenFile(rPath, os.O_RDONLY, 0644); err == nil {
		_, _ = rf.Seek(s.readBytes, io.SeekStart)
		s.readFile = rf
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

func (s *DiskSpooler) segmentFileSizeLocked(segID uint64) int64 {
	if info, err := os.Stat(s.segPath(segID)); err == nil {
		return info.Size()
	}
	return 0
}

// DiskUsage returns the actual bytes occupied by pending segments (0 when empty).
func (s *DiskSpooler) DiskUsage() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.hasPendingLocked() {
		return 0
	}
	var total int64
	for id := s.readSegID; id <= s.writeSegID; id++ {
		total += s.segmentFileSizeLocked(id)
	}
	return total
}

// enforceQuota checks if actual segment disk usage exceeds maxDiskQuota and prunes oldest unread segments.
func (s *DiskSpooler) enforceQuota() {
	for s.readSegID < s.writeSegID {
		var currentUsage int64
		for id := s.readSegID; id <= s.writeSegID; id++ {
			currentUsage += s.segmentFileSizeLocked(id)
		}
		if currentUsage <= s.maxDiskQuota {
			break
		}
		// Drop oldest segment to protect host disk from running out of space
		oldPath := s.segPath(s.readSegID)
		if s.readFile != nil {
			_ = s.readFile.Close()
			s.readFile = nil
		}
		_ = os.Remove(oldPath)
		if cnt, ok := s.segCounts[s.readSegID]; ok {
			if cnt > 0 && s.pendingCount.Add(-cnt) < 0 {
				s.pendingCount.Store(0)
			}
			delete(s.segCounts, s.readSegID)
		}
		s.readSegID++
		s.readBytes = 0
		s.saveMeta()
	}
}

func (s *DiskSpooler) rotateSegmentLocked() error {
	if s.writeFile != nil {
		// Truncate trailing pre-allocated zero padding before closing so readers hit clean io.EOF
		_ = s.writeFile.Truncate(s.writeBytes)
		_ = s.writeFile.Sync()
		_ = s.writeFile.Close()
		s.writeFile = nil
	}

	s.writeSegID++
	wPath := s.segPath(s.writeSegID)
	f, err := os.OpenFile(wPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return fmt.Errorf("failed to create new pre-allocated segment %s: %w", wPath, err)
	}
	_ = f.Truncate(s.maxSegmentSize)
	s.writeFile = f
	s.writeBytes = 0
	s.saveMeta()
	return nil
}

// AppendBatch writes an entire batch of records in ONE single file.WriteAt system call.
// Strictly forbids single-record writes to protect disk IOPS and OS PageCache.
func (s *DiskSpooler) AppendBatch(records []*Record) error {
	if len(records) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.enforceQuota()

	// 1. Pack entire batch into a contiguous pre-allocated byte buffer
	bufPtr := acquireBuffer()
	defer releaseBuffer(bufPtr)

	for _, rec := range records {
		*bufPtr = rec.Encode(*bufPtr)
	}

	batchBytes := int64(len(*bufPtr))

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
	n, err := s.writeFile.WriteAt(*bufPtr, s.writeBytes)
	if err != nil {
		return err
	}
	s.writeBytes += int64(n)
	s.segCounts[s.writeSegID] += int64(len(records))
	s.pendingCount.Add(int64(len(records)))
	s.saveMeta()

	return nil
}

func (s *DiskSpooler) advanceReadSegmentLocked() bool {
	if s.readFile != nil {
		_ = s.readFile.Close()
		s.readFile = nil
	}
	_ = os.Remove(s.segPath(s.readSegID))
	if cnt, ok := s.segCounts[s.readSegID]; ok {
		if cnt > 0 && s.pendingCount.Add(-cnt) < 0 {
			s.pendingCount.Store(0)
		}
		delete(s.segCounts, s.readSegID)
	}

	s.readSegID++
	s.readBytes = 0
	s.saveMeta()

	if s.readSegID > s.writeSegID {
		return false
	}

	nextPath := s.segPath(s.readSegID)
	nextF, err := os.OpenFile(nextPath, os.O_RDONLY, 0644)
	if err != nil {
		return false
	}
	s.readFile = nextF
	return true
}

// ReadBatch reads up to maxCount records from the active read segment.
func (s *DiskSpooler) ReadBatch(maxCount int) ([]*Record, error) {
	if maxCount <= 0 {
		return nil, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.readSegID > s.writeSegID {
		return nil, nil
	}

	if s.readFile == nil {
		rPath := s.segPath(s.readSegID)
		rf, err := os.OpenFile(rPath, os.O_RDONLY, 0644)
		if err != nil {
			return nil, nil // Segment does not exist yet
		}
		_, _ = rf.Seek(s.readBytes, io.SeekStart)
		s.readFile = rf
	}

	records := make([]*Record, 0, maxCount)

	for len(records) < maxCount {
		// Stop if caught up with active write bytes in the same segment
		if s.readSegID == s.writeSegID && s.readBytes >= s.writeBytes {
			s.pendingCount.Store(0)
			clear(s.segCounts)
			break
		}

		rec, bytesRead, err := DecodeRecord(s.readFile)
		if err != nil {
			if errors.Is(err, ErrCorruptRecord) && bytesRead > 0 {
				s.readBytes += int64(bytesRead)
				if s.readSegID == s.writeSegID && s.readBytes > s.writeBytes {
					s.readBytes = s.writeBytes
				}
				_, _ = s.readFile.Seek(s.readBytes, io.SeekStart)
				if cnt := s.segCounts[s.readSegID]; cnt > 0 {
					s.segCounts[s.readSegID] = cnt - 1
				}
				if s.pendingCount.Add(-1) < 0 {
					s.pendingCount.Store(0)
				}
				continue
			}

			// Always rewind file cursor to s.readBytes on DecodeRecord error
			_, _ = s.readFile.Seek(s.readBytes, io.SeekStart)

			if s.readSegID < s.writeSegID {
				if s.advanceReadSegmentLocked() {
					continue
				}
				break
			}

			// Active segment tail corruption / zero-tail / unexpected EOF:
			// safely truncate corrupt tail to s.readBytes so HasPending() never stalls forever.
			if s.readSegID == s.writeSegID && s.readBytes < s.writeBytes {
				s.writeBytes = s.readBytes
				if s.writeFile != nil {
					_ = s.writeFile.Truncate(s.writeBytes)
					if s.writeBytes < s.maxSegmentSize {
						_ = s.writeFile.Truncate(s.maxSegmentSize)
					}
				}
				s.pendingCount.Store(0)
				clear(s.segCounts)
			}
			break
		}

		s.readBytes += int64(bytesRead)
		records = append(records, rec)
		if cnt := s.segCounts[s.readSegID]; cnt > 0 {
			s.segCounts[s.readSegID] = cnt - 1
		}
		if s.pendingCount.Add(-1) < 0 {
			s.pendingCount.Store(0)
		}
	}

	// If we finished reading an older segment right on boundary, advance cleanly
	if s.readSegID == s.writeSegID && s.readBytes >= s.writeBytes {
		s.pendingCount.Store(0)
		clear(s.segCounts)
	}

	s.saveMeta()
	return records, nil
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
		_ = s.writeFile.Truncate(s.writeBytes)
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
