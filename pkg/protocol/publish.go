package protocol

import (
	"encoding/binary"
	"errors"
)

var (
	// ErrInvalidTopicName indicates an invalid topic name in a PUBLISH packet.
	ErrInvalidTopicName = errors.New("invalid topic name in PUBLISH")
)

// PublishPacket represents an MQTT PUBLISH packet (MQTT 3.1.1 and MQTT 5.0).
type PublishPacket struct {
	ProtocolLevel byte
	Dup           bool
	QoS           byte
	Retain        bool
	Topic         string
	PacketID      uint16
	Properties    *Properties // MQTT 5.0 Properties
	Payload       []byte
}

// Type returns the PUBLISH control packet type identifier.
func (p *PublishPacket) Type() byte {
	return PUBLISH
}

// Encode serializes a PUBLISH packet into wire format.
func (p *PublishPacket) Encode() ([]byte, error) {
	if p.QoS > QoS2 || (p.QoS > QoS0 && p.PacketID == 0) {
		return nil, ErrProtocolViolation
	}
	topicLen := len(p.Topic)
	if err := checkFieldLen(topicLen, "topic"); err != nil {
		return nil, err
	}
	remLen := 2 + topicLen + len(p.Payload)
	if p.QoS > QoS0 {
		remLen += 2
	}

	var propBytes []byte
	if p.ProtocolLevel == V50 || (p.ProtocolLevel == 0 && p.Properties != nil && !p.Properties.IsEmpty()) {
		var err error
		propBytes, err = EncodePropertiesChecked(p.Properties)
		if err != nil {
			return nil, err
		}
		remLen += len(propBytes)
	}

	var varByteBuf [4]byte
	varByteLen, err := EncodeRemainingLengthChecked(remLen, varByteBuf[:])
	if err != nil {
		return nil, err
	}

	totalLen := 1 + varByteLen + remLen
	buf := make([]byte, totalLen)

	// Fixed Header Byte 1
	var flags byte
	if p.Dup {
		flags |= 0x08
	}
	flags |= (p.QoS << 1)
	if p.Retain {
		flags |= 0x01
	}
	buf[0] = (PUBLISH << 4) | flags

	// Fixed Header Remaining Length
	copy(buf[1:], varByteBuf[:varByteLen])
	offset := 1 + varByteLen

	// Topic Name
	binary.BigEndian.PutUint16(buf[offset:], uint16(topicLen))
	offset += 2
	copy(buf[offset:], p.Topic)
	offset += topicLen

	// Packet Identifier (if QoS > 0)
	if p.QoS > QoS0 {
		binary.BigEndian.PutUint16(buf[offset:], p.PacketID)
		offset += 2
	}

	// Properties (if present)
	if len(propBytes) > 0 {
		copy(buf[offset:], propBytes)
		offset += len(propBytes)
	}

	// Payload
	copy(buf[offset:], p.Payload)

	return buf, nil
}

// PatchPublishPacketID patches the 2-byte big-endian Packet Identifier in-place inside an
// already-encoded QoS 1/2 PUBLISH wire packet (MQTT 3.1.1 and MQTT 5.0).
// Returns false if wire is not a valid QoS 1/2 PUBLISH frame.
func PatchPublishPacketID(wire []byte, packetID uint16) bool {
	if packetID == 0 || len(wire) < 6 {
		return false
	}
	if (wire[0] >> 4) != PUBLISH {
		return false
	}
	qos := (wire[0] >> 1) & 0x03
	if qos == QoS0 || qos == 3 {
		return false
	}
	remLen, varLen, err := DecodeRemainingLength(wire[1:])
	if err != nil || varLen <= 0 || 1+varLen+remLen > len(wire) {
		return false
	}
	topicStart := 1 + varLen
	if topicStart+2 > len(wire) {
		return false
	}
	topicLen := int(binary.BigEndian.Uint16(wire[topicStart:]))
	pidOffset := topicStart + 2 + topicLen
	if pidOffset+2 > 1+varLen+remLen {
		return false
	}
	binary.BigEndian.PutUint16(wire[pidOffset:], packetID)
	return true
}

// DecodePublish parses a PUBLISH packet from the raw buffer given flags and payload.
func DecodePublish(flags byte, data []byte, protoLevel ...byte) (*PublishPacket, error) {
	dup := (flags & 0x08) != 0
	qos := (flags >> 1) & 0x03
	retain := (flags & 0x01) != 0

	if qos > QoS2 || (qos == QoS0 && dup) {
		return nil, ErrProtocolViolation
	}

	if len(data) < 2 {
		return nil, ErrIncompletePacket
	}

	offset := 0
	topicLen := int(binary.BigEndian.Uint16(data[offset:]))
	offset += 2

	if offset+topicLen > len(data) {
		return nil, ErrIncompletePacket
	}

	topic := string(data[offset : offset+topicLen])
	if topic != "" && !ValidatePublishTopic(topic) {
		return nil, ErrProtocolViolation
	}
	offset += topicLen

	var packetID uint16
	if qos > QoS0 {
		if offset+2 > len(data) {
			return nil, ErrIncompletePacket
		}
		packetID = binary.BigEndian.Uint16(data[offset:])
		if packetID == 0 {
			return nil, ErrProtocolViolation
		}
		offset += 2
	}

	var props *Properties
	isV5 := len(protoLevel) > 0 && protoLevel[0] == V50
	if isV5 {
		if offset >= len(data) {
			return nil, ErrIncompletePacket
		}
		p, consumed, err := DecodePropertiesFor(data[offset:], PUBLISH)
		if err != nil {
			return nil, err
		}
		props = p
		offset += consumed
	}

	if topic == "" {
		if !isV5 || props == nil || props.TopicAlias == nil || *props.TopicAlias == 0 {
			return nil, ErrProtocolViolation
		}
	}

	// The rest is payload (clone so it does not alias the inbound network buffer)
	var payload []byte
	if offset < len(data) {
		payload = append([]byte(nil), data[offset:]...)
	}

	lvl := V311
	if isV5 {
		lvl = V50
	}

	return &PublishPacket{
		ProtocolLevel: lvl,
		Dup:           dup,
		QoS:           qos,
		Retain:        retain,
		Topic:         topic,
		PacketID:      packetID,
		Properties:    props,
		Payload:       payload,
	}, nil
}

// PubackPacket represents an MQTT PUBACK packet (QoS 1 response).
type PubackPacket struct {
	ProtocolLevel byte
	PacketID      uint16
	ReasonCode    byte        // MQTT 5.0 ReasonCode (default 0x00 Success)
	Properties    *Properties // MQTT 5.0 Properties
}

// Type returns the PUBACK control packet type identifier.
func (p *PubackPacket) Type() byte {
	return PUBACK
}

// Encode serializes a PUBACK packet into wire format.
func (p *PubackPacket) Encode() ([]byte, error) {
	return encodeAckPacket(PUBACK, 0x00, p.ProtocolLevel, p.PacketID, p.ReasonCode, p.Properties)
}

// DecodePuback parses PUBACK packets.
func DecodePuback(data []byte, protoLevel ...byte) (*PubackPacket, error) {
	pid, code, props, lvl, err := decodeAckPacket(PUBACK, data, protoLevel...)
	if err != nil {
		return nil, err
	}
	return &PubackPacket{ProtocolLevel: lvl, PacketID: pid, ReasonCode: code, Properties: props}, nil
}

// PubrecPacket represents PUBREC (QoS 2, part 1).
type PubrecPacket struct {
	ProtocolLevel byte
	PacketID      uint16
	ReasonCode    byte
	Properties    *Properties
}

// Type returns the PUBREC control packet type identifier.
func (p *PubrecPacket) Type() byte { return PUBREC }

// Encode serializes a PUBREC packet into wire format.
func (p *PubrecPacket) Encode() ([]byte, error) {
	return encodeAckPacket(PUBREC, 0x00, p.ProtocolLevel, p.PacketID, p.ReasonCode, p.Properties)
}

// DecodePubrec parses a PUBREC packet payload (excluding fixed header).
func DecodePubrec(data []byte, protoLevel ...byte) (*PubrecPacket, error) {
	pid, code, props, lvl, err := decodeAckPacket(PUBREC, data, protoLevel...)
	if err != nil {
		return nil, err
	}
	return &PubrecPacket{ProtocolLevel: lvl, PacketID: pid, ReasonCode: code, Properties: props}, nil
}

// PubrelPacket represents PUBREL (QoS 2, part 2).
type PubrelPacket struct {
	ProtocolLevel byte
	PacketID      uint16
	ReasonCode    byte
	Properties    *Properties
}

// Type returns the PUBREL control packet type identifier.
func (p *PubrelPacket) Type() byte { return PUBREL }

// Encode serializes a PUBREL packet into wire format.
func (p *PubrelPacket) Encode() ([]byte, error) {
	return encodeAckPacket(PUBREL, 0x02, p.ProtocolLevel, p.PacketID, p.ReasonCode, p.Properties) // Bit 1 reserved
}

// DecodePubrel parses a PUBREL packet payload (excluding fixed header).
func DecodePubrel(data []byte, protoLevel ...byte) (*PubrelPacket, error) {
	pid, code, props, lvl, err := decodeAckPacket(PUBREL, data, protoLevel...)
	if err != nil {
		return nil, err
	}
	return &PubrelPacket{ProtocolLevel: lvl, PacketID: pid, ReasonCode: code, Properties: props}, nil
}

// PubcompPacket represents PUBCOMP (QoS 2, part 3).
type PubcompPacket struct {
	ProtocolLevel byte
	PacketID      uint16
	ReasonCode    byte
	Properties    *Properties
}

// Type returns the PUBCOMP control packet type identifier.
func (p *PubcompPacket) Type() byte { return PUBCOMP }

// Encode serializes a PUBCOMP packet into wire format.
func (p *PubcompPacket) Encode() ([]byte, error) {
	return encodeAckPacket(PUBCOMP, 0x00, p.ProtocolLevel, p.PacketID, p.ReasonCode, p.Properties)
}

// DecodePubcomp parses a PUBCOMP packet payload (excluding fixed header).
func DecodePubcomp(data []byte, protoLevel ...byte) (*PubcompPacket, error) {
	pid, code, props, lvl, err := decodeAckPacket(PUBCOMP, data, protoLevel...)
	if err != nil {
		return nil, err
	}
	return &PubcompPacket{ProtocolLevel: lvl, PacketID: pid, ReasonCode: code, Properties: props}, nil
}

// Helper to encode PUBACK/PUBREC/PUBREL/PUBCOMP packets.
func encodeAckPacket(pktType, flags, protoLevel byte, packetID uint16, reasonCode byte, props *Properties) ([]byte, error) {
	if protoLevel == V311 || protoLevel == V31 || (reasonCode == 0 && (props == nil || props.IsEmpty())) {
		// Standard 4-byte 3.1.1 format
		buf := make([]byte, 4)
		buf[0] = (pktType << 4) | flags
		buf[1] = 2
		binary.BigEndian.PutUint16(buf[2:], packetID)
		return buf, nil
	}

	propBytes, err := EncodePropertiesChecked(props)
	if err != nil {
		return nil, err
	}
	remLen := 2 + 1 + len(propBytes) // PacketID (2) + ReasonCode (1) + Properties

	var vb [4]byte
	vbl, err := EncodeRemainingLengthChecked(remLen, vb[:])
	if err != nil {
		return nil, err
	}

	totalLen := 1 + vbl + remLen
	buf := make([]byte, totalLen)
	buf[0] = (pktType << 4) | flags
	copy(buf[1:], vb[:vbl])

	offset := 1 + vbl
	binary.BigEndian.PutUint16(buf[offset:], packetID)
	offset += 2
	buf[offset] = reasonCode
	offset++
	copy(buf[offset:], propBytes)

	return buf, nil
}

// Helper to decode PUBACK/PUBREC/PUBREL/PUBCOMP packets.
func decodeAckPacket(pktType byte, data []byte, protoLevel ...byte) (uint16, byte, *Properties, byte, error) {
	if len(data) < 2 {
		return 0, 0, nil, 0, ErrIncompletePacket
	}
	var lvl byte
	if len(protoLevel) > 0 {
		lvl = protoLevel[0]
	}
	if (lvl == V311 || lvl == V31) && len(data) != 2 {
		return 0, 0, nil, lvl, ErrProtocolViolation
	}
	packetID := binary.BigEndian.Uint16(data[:2])
	if packetID == 0 {
		return 0, 0, nil, lvl, ErrProtocolViolation
	}
	if len(data) == 2 {
		return packetID, ReasonSuccess, nil, lvl, nil
	}

	reasonCode := data[2]
	var props *Properties
	if len(data) > 3 {
		p, consumed, err := DecodePropertiesFor(data[3:], pktType)
		if err != nil {
			return packetID, reasonCode, nil, lvl, err
		}
		if 3+consumed != len(data) {
			return 0, 0, nil, lvl, ErrProtocolViolation
		}
		props = p
	}

	return packetID, reasonCode, props, lvl, nil
}
