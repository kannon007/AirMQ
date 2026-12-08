package pipeline

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"sync"
	"time"
	"unsafe"
)

const maxRecordBodyBytes = 64 * 1024 * 1024 // 64 MiB max single record body

var (
	ErrCorruptRecord     = errors.New("pipeline: corrupt record CRC mismatch")
	ErrInvalidRecordSize = errors.New("pipeline: invalid record size")
)

// Zero-copy string to byte-slice helper (Go 1.20+)
func StringToBytes(s string) []byte {
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

// Zero-copy byte-slice to string helper (Go 1.20+)
func BytesToString(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}

// Record represents a single unified streaming event to be delivered to an external Sink.
type Record struct {
	ID        uint64            `json:"id"`
	RuleID    string            `json:"rule_id,omitempty"`
	BridgeID  string            `json:"bridge_id,omitempty"`
	Topic     string            `json:"topic"`     // Original MQTT topic
	Target    string            `json:"target"`    // Target topic / table in the sink (e.g. Kafka Topic)
	Key       []byte            `json:"key"`       // Routing / Partition key (e.g. ClientID)
	Value     []byte            `json:"value"`     // Payload
	Headers   map[string]string `json:"headers"`   // MQTT 5.0 user properties or metadata
	Timestamp time.Time         `json:"timestamp"` // Ingestion time
	QoS       byte              `json:"qos"`       // MQTT QoS level
}

var recordPool = sync.Pool{
	New: func() any {
		return &Record{
			Key:     make([]byte, 0, 64),
			Value:   make([]byte, 0, 256),
			Headers: make(map[string]string, 4),
		}
	},
}

// AcquireRecord pulls a pre-allocated Record from the pool to achieve 0 heap allocation.
func AcquireRecord() *Record {
	r := recordPool.Get().(*Record)
	r.ID = 0
	r.RuleID = ""
	r.BridgeID = ""
	r.Topic = ""
	r.Target = ""
	r.Key = r.Key[:0]
	r.Value = r.Value[:0]
	r.Timestamp = time.Time{}
	r.QoS = 0
	if r.Headers == nil {
		r.Headers = make(map[string]string, 4)
	} else {
		clear(r.Headers)
	}
	return r
}

const maxPooledSliceCap = 64 * 1024 // 64KB cap for pooled Key/Value slices

// ReleaseRecord returns the Record to the object pool, capping oversized backing arrays.
func ReleaseRecord(r *Record) {
	if r == nil {
		return
	}
	if cap(r.Key) > maxPooledSliceCap {
		r.Key = make([]byte, 0, 64)
	} else {
		r.Key = r.Key[:0]
	}
	if cap(r.Value) > maxPooledSliceCap {
		r.Value = make([]byte, 0, 256)
	} else {
		r.Value = r.Value[:0]
	}
	if len(r.Headers) > 64 {
		r.Headers = make(map[string]string, 4)
	} else if r.Headers != nil {
		clear(r.Headers)
	}
	recordPool.Put(r)
}

// Byte buffer pool for single-syscall batch encoding
var bufferPool = sync.Pool{
	New: func() any {
		// 256KB pre-allocated buffer for block writes
		buf := make([]byte, 0, 256*1024)
		return &buf
	},
}

func acquireBuffer() *[]byte {
	b := bufferPool.Get().(*[]byte)
	*b = (*b)[:0]
	return b
}

func releaseBuffer(b *[]byte) {
	if b != nil {
		if cap(*b) > 1024*1024 {
			return // Discard buffer if grown abnormally large
		}
		bufferPool.Put(b)
	}
}

// Encode appends a serialized binary frame with CRC32 checksum into the provided buffer.
// Returns ErrInvalidRecordSize if any uint16-prefixed field, header count, or total body exceeds bounds.
func (r *Record) Encode(dest []byte) ([]byte, error) {
	topicBytes := StringToBytes(r.Topic)
	targetBytes := StringToBytes(r.Target)
	bridgeBytes := StringToBytes(r.BridgeID)
	ruleBytes := StringToBytes(r.RuleID)

	if len(topicBytes) > math.MaxUint16 ||
		len(targetBytes) > math.MaxUint16 ||
		len(bridgeBytes) > math.MaxUint16 ||
		len(ruleBytes) > math.MaxUint16 ||
		len(r.Headers) > math.MaxUint16 {
		return dest, ErrInvalidRecordSize
	}

	headersLen := 2
	for k, v := range r.Headers {
		if len(k) > math.MaxUint16 || len(v) > math.MaxUint16 {
			return dest, ErrInvalidRecordSize
		}
		headersLen += 2 + len(k) + 2 + len(v)
	}

	bodyLen := 8 + 8 + 1 + 2 + len(topicBytes) + 2 + len(targetBytes) + 2 + len(bridgeBytes) + 2 + len(ruleBytes) + 4 + len(r.Key) + 4 + len(r.Value) + headersLen
	if bodyLen <= 0 || bodyLen > maxRecordBodyBytes {
		return dest, ErrInvalidRecordSize
	}
	totalLen := 4 + bodyLen + 4 // 4-byte len prefix + body + 4-byte CRC32

	startIdx := len(dest)
	if cap(dest)-startIdx >= totalLen {
		dest = dest[:startIdx+totalLen]
	} else {
		grown := make([]byte, startIdx+totalLen)
		copy(grown, dest)
		dest = grown
	}
	buf := dest[startIdx:]

	binary.BigEndian.PutUint32(buf[:4], uint32(bodyLen))

	offset := 4
	binary.BigEndian.PutUint64(buf[offset:offset+8], r.ID)
	offset += 8

	binary.BigEndian.PutUint64(buf[offset:offset+8], uint64(r.Timestamp.UnixNano()))
	offset += 8

	buf[offset] = r.QoS
	offset++

	binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(len(topicBytes)))
	offset += 2
	copy(buf[offset:], topicBytes)
	offset += len(topicBytes)

	binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(len(targetBytes)))
	offset += 2
	copy(buf[offset:], targetBytes)
	offset += len(targetBytes)

	binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(len(bridgeBytes)))
	offset += 2
	copy(buf[offset:], bridgeBytes)
	offset += len(bridgeBytes)

	binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(len(ruleBytes)))
	offset += 2
	copy(buf[offset:], ruleBytes)
	offset += len(ruleBytes)

	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(len(r.Key)))
	offset += 4
	copy(buf[offset:], r.Key)
	offset += len(r.Key)

	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(len(r.Value)))
	offset += 4
	copy(buf[offset:], r.Value)
	offset += len(r.Value)

	binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(len(r.Headers)))
	offset += 2
	for k, v := range r.Headers {
		kB := StringToBytes(k)
		binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(len(kB)))
		offset += 2
		copy(buf[offset:], kB)
		offset += len(kB)

		vB := StringToBytes(v)
		binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(len(vB)))
		offset += 2
		copy(buf[offset:], vB)
		offset += len(vB)
	}

	// Calculate CRC32 of body
	checksum := crc32.ChecksumIEEE(buf[4:offset])
	binary.BigEndian.PutUint32(buf[offset:offset+4], checksum)

	return dest, nil
}

// DecodeRecord decodes a binary frame from a stream or byte slice.
func DecodeRecord(r io.Reader) (*Record, int, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, 0, err
	}
	bodyLen := int(binary.BigEndian.Uint32(lenBuf[:]))
	if bodyLen <= 0 || bodyLen > maxRecordBodyBytes { // max 64MB single record sanity check
		return nil, 4, ErrInvalidRecordSize
	}

	data := make([]byte, bodyLen+4) // body + CRC32
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, 4, err
	}

	expectedCRC := binary.BigEndian.Uint32(data[bodyLen : bodyLen+4])
	actualCRC := crc32.ChecksumIEEE(data[:bodyLen])
	if expectedCRC != actualCRC {
		return nil, 4 + bodyLen + 4, ErrCorruptRecord
	}

	totalBytes := 4 + bodyLen + 4
	if bodyLen < 8+8+1+2+2+2+2+4+4+2 {
		return nil, totalBytes, ErrCorruptRecord
	}

	rec := &Record{}
	offset := 0

	rec.ID = binary.BigEndian.Uint64(data[offset : offset+8])
	offset += 8

	unixNano := int64(binary.BigEndian.Uint64(data[offset : offset+8]))
	rec.Timestamp = time.Unix(0, unixNano)
	offset += 8

	rec.QoS = data[offset]
	offset++

	topLen := int(binary.BigEndian.Uint16(data[offset : offset+2]))
	offset += 2
	if offset+topLen+2 > bodyLen {
		return nil, totalBytes, ErrCorruptRecord
	}
	rec.Topic = string(data[offset : offset+topLen])
	offset += topLen

	tgtLen := int(binary.BigEndian.Uint16(data[offset : offset+2]))
	offset += 2
	if offset+tgtLen+2 > bodyLen {
		return nil, totalBytes, ErrCorruptRecord
	}
	rec.Target = string(data[offset : offset+tgtLen])
	offset += tgtLen

	bridgeLen := int(binary.BigEndian.Uint16(data[offset : offset+2]))
	offset += 2
	if offset+bridgeLen+2 > bodyLen {
		return nil, totalBytes, ErrCorruptRecord
	}
	if bridgeLen > 0 {
		rec.BridgeID = string(data[offset : offset+bridgeLen])
		offset += bridgeLen
	}

	ruleLen := int(binary.BigEndian.Uint16(data[offset : offset+2]))
	offset += 2
	if offset+ruleLen+4 > bodyLen {
		return nil, totalBytes, ErrCorruptRecord
	}
	if ruleLen > 0 {
		rec.RuleID = string(data[offset : offset+ruleLen])
		offset += ruleLen
	}

	keyLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))
	offset += 4
	if keyLen < 0 || offset+keyLen+4 > bodyLen {
		return nil, totalBytes, ErrCorruptRecord
	}
	if keyLen > 0 {
		rec.Key = make([]byte, keyLen)
		copy(rec.Key, data[offset:offset+keyLen])
		offset += keyLen
	}

	valLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))
	offset += 4
	if valLen < 0 || offset+valLen+2 > bodyLen {
		return nil, totalBytes, ErrCorruptRecord
	}
	if valLen > 0 {
		rec.Value = make([]byte, valLen)
		copy(rec.Value, data[offset:offset+valLen])
		offset += valLen
	}

	hCount := int(binary.BigEndian.Uint16(data[offset : offset+2]))
	offset += 2
	if hCount > 0 {
		rec.Headers = make(map[string]string, hCount)
		for i := 0; i < hCount; i++ {
			if offset+2 > bodyLen {
				return nil, totalBytes, ErrCorruptRecord
			}
			kLen := int(binary.BigEndian.Uint16(data[offset : offset+2]))
			offset += 2
			if offset+kLen+2 > bodyLen {
				return nil, totalBytes, ErrCorruptRecord
			}
			k := string(data[offset : offset+kLen])
			offset += kLen

			vLen := int(binary.BigEndian.Uint16(data[offset : offset+2]))
			offset += 2
			if offset+vLen > bodyLen {
				return nil, totalBytes, ErrCorruptRecord
			}
			v := string(data[offset : offset+vLen])
			offset += vLen

			rec.Headers[k] = v
		}
	}

	if offset != bodyLen {
		return nil, totalBytes, ErrCorruptRecord
	}

	return rec, totalBytes, nil
}
