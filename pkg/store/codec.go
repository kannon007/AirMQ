package store

import (
	"encoding/binary"
	"errors"
	"hash/crc32"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

// MaxStoreFrameBytes caps the maximum size of any single binary store frame (16 MiB)
// to bound memory allocation during WAL, snapshot, and segment decoding.
const MaxStoreFrameBytes = 16 * 1024 * 1024

// ErrCorruptRecord indicates a truncated, malformed, or checksum-mismatched binary store record.
var ErrCorruptRecord = errors.New("store: corrupt binary record")

const (
	propBitPayloadFormat uint32 = 1 << iota
	propBitMessageExpiry
	propBitContentType
	propBitResponseTopic
	propBitCorrelationData
	propBitSubID
	propBitSubIDs
	propBitSessionExpiry
	propBitAssignedClientID
	propBitServerKeepAlive
	propBitAuthMethod
	propBitAuthData
	propBitReqProblemInfo
	propBitWillDelay
	propBitReqRespInfo
	propBitRespInfo
	propBitServerRef
	propBitReasonString
	propBitReceiveMax
	propBitTopicAliasMax
	propBitTopicAlias
	propBitMaxQoS
	propBitRetainAvail
	propBitUserProps
	propBitMaxPacketSize
	propBitWildcardAvail
	propBitSubIDAvail
	propBitSharedAvail
)

type binWriter struct {
	buf []byte
}

func (w *binWriter) writeByte(b byte) {
	w.buf = append(w.buf, b)
}

func (w *binWriter) writeBool(v bool) {
	if v {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}

func (w *binWriter) writeUint16(v uint16) {
	w.buf = binary.BigEndian.AppendUint16(w.buf, v)
}

func (w *binWriter) writeUint32(v uint32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, v)
}

func (w *binWriter) writeUint64(v uint64) {
	w.buf = binary.BigEndian.AppendUint64(w.buf, v)
}

func (w *binWriter) writeInt64(v int64) {
	w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(v))
}

func (w *binWriter) writeString(s string) {
	w.writeUint32(uint32(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *binWriter) writeBytes(b []byte) {
	if b == nil {
		w.writeUint32(0xFFFFFFFF)
		return
	}
	w.writeUint32(uint32(len(b)))
	w.buf = append(w.buf, b...)
}

type binReader struct {
	data []byte
	pos  int
}

func (r *binReader) remaining() int {
	return len(r.data) - r.pos
}

// readCount reads a uint32 element count and validates in uint64 arithmetic that
// cnt * minElemBytes <= remaining bytes, preventing OOM panics from corrupt counts.
func (r *binReader) readCount(minElemBytes int) (int, bool) {
	cnt, err := r.readUint32()
	if err != nil {
		return 0, false
	}
	if minElemBytes <= 0 {
		minElemBytes = 1
	}
	rem := r.remaining()
	if rem < 0 || uint64(cnt)*uint64(minElemBytes) > uint64(rem) {
		return 0, false
	}
	return int(cnt), true
}

func (r *binReader) readByte() (byte, error) {
	if r.remaining() < 1 {
		return 0, ErrCorruptRecord
	}
	b := r.data[r.pos]
	r.pos++
	return b, nil
}

func (r *binReader) readBool() (bool, error) {
	b, err := r.readByte()
	return b != 0, err
}

func (r *binReader) readUint16() (uint16, error) {
	if r.remaining() < 2 {
		return 0, ErrCorruptRecord
	}
	v := binary.BigEndian.Uint16(r.data[r.pos:])
	r.pos += 2
	return v, nil
}

func (r *binReader) readUint32() (uint32, error) {
	if r.remaining() < 4 {
		return 0, ErrCorruptRecord
	}
	v := binary.BigEndian.Uint32(r.data[r.pos:])
	r.pos += 4
	return v, nil
}

func (r *binReader) readUint64() (uint64, error) {
	if r.remaining() < 8 {
		return 0, ErrCorruptRecord
	}
	v := binary.BigEndian.Uint64(r.data[r.pos:])
	r.pos += 8
	return v, nil
}

func (r *binReader) readInt64() (int64, error) {
	v, err := r.readUint64()
	return int64(v), err
}

func (r *binReader) readString() (string, error) {
	n, err := r.readUint32()
	if err != nil {
		return "", err
	}
	if uint64(n) > uint64(r.remaining()) {
		return "", ErrCorruptRecord
	}
	s := string(r.data[r.pos : r.pos+int(n)])
	r.pos += int(n)
	return s, nil
}

func (r *binReader) readBytes() ([]byte, error) {
	n, err := r.readUint32()
	if err != nil {
		return nil, err
	}
	if n == 0xFFFFFFFF {
		return nil, nil
	}
	if uint64(n) > uint64(r.remaining()) {
		return nil, ErrCorruptRecord
	}
	b := make([]byte, int(n))
	copy(b, r.data[r.pos:r.pos+int(n)])
	r.pos += int(n)
	return b, nil
}

func (w *binWriter) writeProperties(p *protocol.Properties) {
	if p == nil {
		w.writeByte(0)
		return
	}
	var mask uint32
	if p.PayloadFormatIndicator != nil {
		mask |= propBitPayloadFormat
	}
	if p.MessageExpiryInterval != nil {
		mask |= propBitMessageExpiry
	}
	if p.ContentType != "" {
		mask |= propBitContentType
	}
	if p.ResponseTopic != "" {
		mask |= propBitResponseTopic
	}
	if p.CorrelationData != nil {
		mask |= propBitCorrelationData
	}
	if p.SubscriptionIdentifier != nil {
		mask |= propBitSubID
	}
	if len(p.SubscriptionIdentifiers) > 0 {
		mask |= propBitSubIDs
	}
	if p.SessionExpiryInterval != nil {
		mask |= propBitSessionExpiry
	}
	if p.AssignedClientIdentifier != "" {
		mask |= propBitAssignedClientID
	}
	if p.ServerKeepAlive != nil {
		mask |= propBitServerKeepAlive
	}
	if p.AuthenticationMethod != "" {
		mask |= propBitAuthMethod
	}
	if p.AuthenticationData != nil {
		mask |= propBitAuthData
	}
	if p.RequestProblemInformation != nil {
		mask |= propBitReqProblemInfo
	}
	if p.WillDelayInterval != nil {
		mask |= propBitWillDelay
	}
	if p.RequestResponseInformation != nil {
		mask |= propBitReqRespInfo
	}
	if p.ResponseInformation != "" {
		mask |= propBitRespInfo
	}
	if p.ServerReference != "" {
		mask |= propBitServerRef
	}
	if p.ReasonString != "" {
		mask |= propBitReasonString
	}
	if p.ReceiveMaximum != nil {
		mask |= propBitReceiveMax
	}
	if p.TopicAliasMaximum != nil {
		mask |= propBitTopicAliasMax
	}
	if p.TopicAlias != nil {
		mask |= propBitTopicAlias
	}
	if p.MaximumQoS != nil {
		mask |= propBitMaxQoS
	}
	if p.RetainAvailable != nil {
		mask |= propBitRetainAvail
	}
	if len(p.UserProperties) > 0 {
		mask |= propBitUserProps
	}
	if p.MaximumPacketSize != nil {
		mask |= propBitMaxPacketSize
	}
	if p.WildcardSubscriptionAvailable != nil {
		mask |= propBitWildcardAvail
	}
	if p.SubscriptionIdentifierAvailable != nil {
		mask |= propBitSubIDAvail
	}
	if p.SharedSubscriptionAvailable != nil {
		mask |= propBitSharedAvail
	}

	if mask == 0 {
		w.writeByte(0)
		return
	}
	w.writeByte(1)
	w.writeUint32(mask)

	if mask&propBitPayloadFormat != 0 {
		w.writeByte(*p.PayloadFormatIndicator)
	}
	if mask&propBitMessageExpiry != 0 {
		w.writeUint32(*p.MessageExpiryInterval)
	}
	if mask&propBitContentType != 0 {
		w.writeString(p.ContentType)
	}
	if mask&propBitResponseTopic != 0 {
		w.writeString(p.ResponseTopic)
	}
	if mask&propBitCorrelationData != 0 {
		w.writeBytes(p.CorrelationData)
	}
	if mask&propBitSubID != 0 {
		w.writeUint32(uint32(*p.SubscriptionIdentifier))
	}
	if mask&propBitSubIDs != 0 {
		w.writeUint32(uint32(len(p.SubscriptionIdentifiers)))
		for _, id := range p.SubscriptionIdentifiers {
			w.writeUint32(uint32(id))
		}
	}
	if mask&propBitSessionExpiry != 0 {
		w.writeUint32(*p.SessionExpiryInterval)
	}
	if mask&propBitAssignedClientID != 0 {
		w.writeString(p.AssignedClientIdentifier)
	}
	if mask&propBitServerKeepAlive != 0 {
		w.writeUint16(*p.ServerKeepAlive)
	}
	if mask&propBitAuthMethod != 0 {
		w.writeString(p.AuthenticationMethod)
	}
	if mask&propBitAuthData != 0 {
		w.writeBytes(p.AuthenticationData)
	}
	if mask&propBitReqProblemInfo != 0 {
		w.writeByte(*p.RequestProblemInformation)
	}
	if mask&propBitWillDelay != 0 {
		w.writeUint32(*p.WillDelayInterval)
	}
	if mask&propBitReqRespInfo != 0 {
		w.writeByte(*p.RequestResponseInformation)
	}
	if mask&propBitRespInfo != 0 {
		w.writeString(p.ResponseInformation)
	}
	if mask&propBitServerRef != 0 {
		w.writeString(p.ServerReference)
	}
	if mask&propBitReasonString != 0 {
		w.writeString(p.ReasonString)
	}
	if mask&propBitReceiveMax != 0 {
		w.writeUint16(*p.ReceiveMaximum)
	}
	if mask&propBitTopicAliasMax != 0 {
		w.writeUint16(*p.TopicAliasMaximum)
	}
	if mask&propBitTopicAlias != 0 {
		w.writeUint16(*p.TopicAlias)
	}
	if mask&propBitMaxQoS != 0 {
		w.writeByte(*p.MaximumQoS)
	}
	if mask&propBitRetainAvail != 0 {
		w.writeByte(*p.RetainAvailable)
	}
	if mask&propBitUserProps != 0 {
		w.writeUint32(uint32(len(p.UserProperties)))
		for _, up := range p.UserProperties {
			w.writeString(up.Key)
			w.writeString(up.Value)
		}
	}
	if mask&propBitMaxPacketSize != 0 {
		w.writeUint32(*p.MaximumPacketSize)
	}
	if mask&propBitWildcardAvail != 0 {
		w.writeByte(*p.WildcardSubscriptionAvailable)
	}
	if mask&propBitSubIDAvail != 0 {
		w.writeByte(*p.SubscriptionIdentifierAvailable)
	}
	if mask&propBitSharedAvail != 0 {
		w.writeByte(*p.SharedSubscriptionAvailable)
	}
}

func (r *binReader) readProperties() (*protocol.Properties, error) {
	has, err := r.readByte()
	if err != nil {
		return nil, err
	}
	if has == 0 {
		return nil, nil
	}
	mask, err := r.readUint32()
	if err != nil {
		return nil, err
	}
	p := &protocol.Properties{}
	if mask&propBitPayloadFormat != 0 {
		v, err := r.readByte()
		if err != nil {
			return nil, err
		}
		p.PayloadFormatIndicator = &v
	}
	if mask&propBitMessageExpiry != 0 {
		v, err := r.readUint32()
		if err != nil {
			return nil, err
		}
		p.MessageExpiryInterval = &v
	}
	if mask&propBitContentType != 0 {
		v, err := r.readString()
		if err != nil {
			return nil, err
		}
		p.ContentType = v
	}
	if mask&propBitResponseTopic != 0 {
		v, err := r.readString()
		if err != nil {
			return nil, err
		}
		p.ResponseTopic = v
	}
	if mask&propBitCorrelationData != 0 {
		v, err := r.readBytes()
		if err != nil {
			return nil, err
		}
		p.CorrelationData = v
	}
	if mask&propBitSubID != 0 {
		v, err := r.readUint32()
		if err != nil {
			return nil, err
		}
		iv := int(v)
		p.SubscriptionIdentifier = &iv
	}
	if mask&propBitSubIDs != 0 {
		cnt, ok := r.readCount(4)
		if !ok {
			return nil, ErrCorruptRecord
		}
		ids := make([]int, cnt)
		for i := range ids {
			v, err := r.readUint32()
			if err != nil {
				return nil, err
			}
			ids[i] = int(v)
		}
		p.SubscriptionIdentifiers = ids
	}
	if mask&propBitSessionExpiry != 0 {
		v, err := r.readUint32()
		if err != nil {
			return nil, err
		}
		p.SessionExpiryInterval = &v
	}
	if mask&propBitAssignedClientID != 0 {
		v, err := r.readString()
		if err != nil {
			return nil, err
		}
		p.AssignedClientIdentifier = v
	}
	if mask&propBitServerKeepAlive != 0 {
		v, err := r.readUint16()
		if err != nil {
			return nil, err
		}
		p.ServerKeepAlive = &v
	}
	if mask&propBitAuthMethod != 0 {
		v, err := r.readString()
		if err != nil {
			return nil, err
		}
		p.AuthenticationMethod = v
	}
	if mask&propBitAuthData != 0 {
		v, err := r.readBytes()
		if err != nil {
			return nil, err
		}
		p.AuthenticationData = v
	}
	if mask&propBitReqProblemInfo != 0 {
		v, err := r.readByte()
		if err != nil {
			return nil, err
		}
		p.RequestProblemInformation = &v
	}
	if mask&propBitWillDelay != 0 {
		v, err := r.readUint32()
		if err != nil {
			return nil, err
		}
		p.WillDelayInterval = &v
	}
	if mask&propBitReqRespInfo != 0 {
		v, err := r.readByte()
		if err != nil {
			return nil, err
		}
		p.RequestResponseInformation = &v
	}
	if mask&propBitRespInfo != 0 {
		v, err := r.readString()
		if err != nil {
			return nil, err
		}
		p.ResponseInformation = v
	}
	if mask&propBitServerRef != 0 {
		v, err := r.readString()
		if err != nil {
			return nil, err
		}
		p.ServerReference = v
	}
	if mask&propBitReasonString != 0 {
		v, err := r.readString()
		if err != nil {
			return nil, err
		}
		p.ReasonString = v
	}
	if mask&propBitReceiveMax != 0 {
		v, err := r.readUint16()
		if err != nil {
			return nil, err
		}
		p.ReceiveMaximum = &v
	}
	if mask&propBitTopicAliasMax != 0 {
		v, err := r.readUint16()
		if err != nil {
			return nil, err
		}
		p.TopicAliasMaximum = &v
	}
	if mask&propBitTopicAlias != 0 {
		v, err := r.readUint16()
		if err != nil {
			return nil, err
		}
		p.TopicAlias = &v
	}
	if mask&propBitMaxQoS != 0 {
		v, err := r.readByte()
		if err != nil {
			return nil, err
		}
		p.MaximumQoS = &v
	}
	if mask&propBitRetainAvail != 0 {
		v, err := r.readByte()
		if err != nil {
			return nil, err
		}
		p.RetainAvailable = &v
	}
	if mask&propBitUserProps != 0 {
		cnt, ok := r.readCount(8)
		if !ok {
			return nil, ErrCorruptRecord
		}
		ups := make([]protocol.UserPropertyEntry, cnt)
		for i := range ups {
			k, err := r.readString()
			if err != nil {
				return nil, err
			}
			v, err := r.readString()
			if err != nil {
				return nil, err
			}
			ups[i] = protocol.UserPropertyEntry{Key: k, Value: v}
		}
		p.UserProperties = ups
	}
	if mask&propBitMaxPacketSize != 0 {
		v, err := r.readUint32()
		if err != nil {
			return nil, err
		}
		p.MaximumPacketSize = &v
	}
	if mask&propBitWildcardAvail != 0 {
		v, err := r.readByte()
		if err != nil {
			return nil, err
		}
		p.WildcardSubscriptionAvailable = &v
	}
	if mask&propBitSubIDAvail != 0 {
		v, err := r.readByte()
		if err != nil {
			return nil, err
		}
		p.SubscriptionIdentifierAvailable = &v
	}
	if mask&propBitSharedAvail != 0 {
		v, err := r.readByte()
		if err != nil {
			return nil, err
		}
		p.SharedSubscriptionAvailable = &v
	}
	return p, nil
}

func (w *binWriter) writeStoredMessage(sm *StoredMessage) {
	w.writeString(sm.Topic)
	w.writeBytes(sm.Payload)
	w.writeByte(sm.QoS)
	w.writeBool(sm.Retain)
	w.writeUint16(sm.PacketID)
	w.writeInt64(sm.SavedAt)
	w.writeInt64(sm.SavedAtNano)
	w.writeProperties(sm.Properties)
}

func (r *binReader) readStoredMessage() (*StoredMessage, error) {
	topic, err := r.readString()
	if err != nil {
		return nil, err
	}
	payload, err := r.readBytes()
	if err != nil {
		return nil, err
	}
	qos, err := r.readByte()
	if err != nil {
		return nil, err
	}
	retain, err := r.readBool()
	if err != nil {
		return nil, err
	}
	pid, err := r.readUint16()
	if err != nil {
		return nil, err
	}
	savedAt, err := r.readInt64()
	if err != nil {
		return nil, err
	}
	savedAtNano, err := r.readInt64()
	if err != nil {
		return nil, err
	}
	props, err := r.readProperties()
	if err != nil {
		return nil, err
	}
	return &StoredMessage{
		Topic:       topic,
		Payload:     payload,
		QoS:         qos,
		Retain:      retain,
		PacketID:    pid,
		Properties:  props,
		SavedAt:     savedAt,
		SavedAtNano: savedAtNano,
	}, nil
}

func (w *binWriter) writePublishPacket(pkt *protocol.PublishPacket) {
	if pkt == nil {
		w.writeByte(0)
		return
	}
	w.writeByte(1)
	w.writeByte(pkt.ProtocolLevel)
	w.writeBool(pkt.Dup)
	w.writeByte(pkt.QoS)
	w.writeBool(pkt.Retain)
	w.writeString(pkt.Topic)
	w.writeUint16(pkt.PacketID)
	w.writeBytes(pkt.Payload)
	w.writeProperties(pkt.Properties)
}

func (r *binReader) readPublishPacket() (*protocol.PublishPacket, error) {
	present, err := r.readByte()
	if err != nil {
		return nil, err
	}
	if present == 0 {
		return nil, nil
	}
	level, err := r.readByte()
	if err != nil {
		return nil, err
	}
	dup, err := r.readBool()
	if err != nil {
		return nil, err
	}
	qos, err := r.readByte()
	if err != nil {
		return nil, err
	}
	retain, err := r.readBool()
	if err != nil {
		return nil, err
	}
	topic, err := r.readString()
	if err != nil {
		return nil, err
	}
	pid, err := r.readUint16()
	if err != nil {
		return nil, err
	}
	payload, err := r.readBytes()
	if err != nil {
		return nil, err
	}
	props, err := r.readProperties()
	if err != nil {
		return nil, err
	}
	return &protocol.PublishPacket{
		ProtocolLevel: level,
		Dup:           dup,
		QoS:           qos,
		Retain:        retain,
		Topic:         topic,
		PacketID:      pid,
		Payload:       payload,
		Properties:    props,
	}, nil
}

func (w *binWriter) writePersistedSession(sess *PersistedSession) {
	w.writeString(sess.ClientID)
	w.writeBool(sess.CleanSession)
	w.writeUint32(sess.ExpiryInterval)
	w.writeInt64(sess.DisconnectedAt)

	w.writeUint32(uint32(len(sess.Subscriptions)))
	for topic, sub := range sess.Subscriptions {
		w.writeString(topic)
		w.writeByte(sub.QoS)
		w.writeBool(sub.NoLocal)
		w.writeBool(sub.RetainAsPublished)
		w.writeByte(sub.RetainHandling)
		w.writeUint32(uint32(sub.SubscriptionID))
	}

	w.writeUint32(uint32(len(sess.Inflight)))
	for i := range sess.Inflight {
		inf := &sess.Inflight[i]
		w.writeUint16(inf.PacketID)
		w.writeByte(inf.State)
		w.writeStoredMessage(&inf.Message)
	}

	w.writeUint32(uint32(len(sess.QoS2Inflight)))
	for _, pid := range sess.QoS2Inflight {
		w.writeUint16(pid)
	}

	w.writeUint32(uint32(len(sess.QoS2Packets)))
	for _, pkt := range sess.QoS2Packets {
		w.writePublishPacket(pkt)
	}
}

func (r *binReader) readPersistedSession() (*PersistedSession, error) {
	cid, err := r.readString()
	if err != nil {
		return nil, err
	}
	clean, err := r.readBool()
	if err != nil {
		return nil, err
	}
	exp, err := r.readUint32()
	if err != nil {
		return nil, err
	}
	discAt, err := r.readInt64()
	if err != nil {
		return nil, err
	}

	subCnt, ok := r.readCount(12)
	if !ok {
		return nil, ErrCorruptRecord
	}
	var subs map[string]PersistedSub
	if subCnt > 0 {
		subs = make(map[string]PersistedSub, subCnt)
		for i := 0; i < subCnt; i++ {
			topic, err := r.readString()
			if err != nil {
				return nil, err
			}
			qos, err := r.readByte()
			if err != nil {
				return nil, err
			}
			noLocal, err := r.readBool()
			if err != nil {
				return nil, err
			}
			rap, err := r.readBool()
			if err != nil {
				return nil, err
			}
			rh, err := r.readByte()
			if err != nil {
				return nil, err
			}
			subID, err := r.readUint32()
			if err != nil {
				return nil, err
			}
			subs[topic] = PersistedSub{
				QoS:               qos,
				NoLocal:           noLocal,
				RetainAsPublished: rap,
				RetainHandling:    rh,
				SubscriptionID:    int(subID),
			}
		}
	}

	infCnt, ok := r.readCount(32)
	if !ok {
		return nil, ErrCorruptRecord
	}
	var inflight []PersistedInflight
	if infCnt > 0 {
		inflight = make([]PersistedInflight, infCnt)
		for i := 0; i < infCnt; i++ {
			pid, err := r.readUint16()
			if err != nil {
				return nil, err
			}
			state, err := r.readByte()
			if err != nil {
				return nil, err
			}
			sm, err := r.readStoredMessage()
			if err != nil {
				return nil, err
			}
			inflight[i] = PersistedInflight{
				PacketID: pid,
				State:    state,
				Message:  *sm,
			}
		}
	}

	q2Cnt, ok := r.readCount(2)
	if !ok {
		return nil, ErrCorruptRecord
	}
	var qos2 []uint16
	if q2Cnt > 0 {
		qos2 = make([]uint16, q2Cnt)
		for i := range qos2 {
			pid, err := r.readUint16()
			if err != nil {
				return nil, err
			}
			qos2[i] = pid
		}
	}

	q2PktCnt, ok := r.readCount(1)
	if !ok {
		return nil, ErrCorruptRecord
	}
	var qos2Pkts []*protocol.PublishPacket
	if q2PktCnt > 0 {
		qos2Pkts = make([]*protocol.PublishPacket, q2PktCnt)
		for i := range qos2Pkts {
			pkt, err := r.readPublishPacket()
			if err != nil {
				return nil, err
			}
			qos2Pkts[i] = pkt
		}
	}

	return &PersistedSession{
		ClientID:       cid,
		CleanSession:   clean,
		ExpiryInterval: exp,
		DisconnectedAt: discAt,
		Subscriptions:  subs,
		Inflight:       inflight,
		QoS2Inflight:   qos2,
		QoS2Packets:    qos2Pkts,
	}, nil
}

// wrapFrame wraps payload in a 8-byte header: [uint32 length][uint32 crc32-ieee][payload].
func wrapFrame(payload []byte) []byte {
	frame := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(payload))
	copy(frame[8:], payload)
	return frame
}

// verifyFrame checks checksum of a raw payload against expectedCRC.
func verifyFrame(payload []byte, expectedCRC uint32) bool {
	return crc32.ChecksumIEEE(payload) == expectedCRC
}
