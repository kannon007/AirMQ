package protocol

import (
	"fmt"
)

// DefaultMaxPacketSize defines the default maximum wire packet size (4 MiB).
const DefaultMaxPacketSize = 4 * 1024 * 1024

// DecodePacket tries to parse a complete MQTT packet from the buffer using DefaultMaxPacketSize.
// It returns the parsed packet, the total bytes consumed, and any error.
// If the buffer doesn't yet contain a full packet, it returns (nil, 0, nil).
func DecodePacket(buf []byte, protoLevel ...byte) (Packet, int, error) {
	return DecodePacketLimit(buf, DefaultMaxPacketSize, protoLevel...)
}

// DecodePacketLimit tries to parse a complete MQTT packet from the buffer enforcing maxPacketSize.
// If maxPacketSize > 0 and totalLen exceeds maxPacketSize, ErrPacketTooLarge is returned immediately
// after decoding the remaining length, before waiting for the full packet body.
func DecodePacketLimit(buf []byte, maxPacketSize int, protoLevel ...byte) (Packet, int, error) {
	if len(buf) < 2 {
		return nil, 0, nil // need more data
	}

	headerByte := buf[0]
	packetType := headerByte >> 4
	flags := headerByte & 0x0F

	switch packetType {
	case CONNECT, CONNACK, PUBACK, PUBREC, PUBCOMP, SUBACK, UNSUBACK, PINGREQ, PINGRESP, DISCONNECT:
		if flags != 0x00 {
			return nil, 0, ErrProtocolViolation
		}
	case AUTH:
		if flags != 0x00 {
			return nil, 0, ErrProtocolViolation
		}
		if len(protoLevel) > 0 && protoLevel[0] != V50 {
			return nil, 0, ErrProtocolViolation
		}
	case PUBREL, SUBSCRIBE, UNSUBSCRIBE:
		if flags != 0x02 {
			return nil, 0, ErrProtocolViolation
		}
	case PUBLISH:
		qos := (flags >> 1) & 0x03
		dup := (flags & 0x08) != 0
		if qos == 3 || (qos == 0 && dup) {
			return nil, 0, ErrProtocolViolation
		}
	default:
		return nil, 0, fmt.Errorf("%w: %d", ErrInvalidPacketType, packetType)
	}

	remLen, lenBytes, err := DecodeRemainingLength(buf[1:])
	if err != nil {
		if err == ErrIncompletePacket {
			return nil, 0, nil // need more data
		}
		return nil, 0, err
	}

	totalLen := 1 + lenBytes + remLen
	if maxPacketSize > 0 && totalLen > maxPacketSize {
		return nil, 0, ErrPacketTooLarge
	}

	if (packetType == PINGREQ || packetType == PINGRESP) && remLen != 0 {
		return nil, 0, ErrProtocolViolation
	}

	if len(buf) < totalLen {
		return nil, 0, nil // need more data
	}

	payload := buf[1+lenBytes : totalLen]

	var pkt Packet
	switch packetType {
	case CONNECT:
		pkt, err = DecodeConnect(payload)
	case CONNACK:
		pkt, err = DecodeConnack(payload)
	case PUBLISH:
		pkt, err = DecodePublish(flags, payload, protoLevel...)
	case PUBACK:
		pkt, err = DecodePuback(payload, protoLevel...)
	case PUBREC:
		pkt, err = DecodePubrec(payload, protoLevel...)
	case PUBREL:
		pkt, err = DecodePubrel(payload, protoLevel...)
	case PUBCOMP:
		pkt, err = DecodePubcomp(payload, protoLevel...)
	case SUBSCRIBE:
		pkt, err = DecodeSubscribe(payload, protoLevel...)
	case SUBACK:
		pkt, err = DecodeSuback(payload, protoLevel...)
	case UNSUBSCRIBE:
		pkt, err = DecodeUnsubscribe(payload, protoLevel...)
	case UNSUBACK:
		pkt, err = DecodeUnsuback(payload, protoLevel...)
	case PINGREQ:
		pkt = &PingreqPacket{}
	case PINGRESP:
		pkt = &PingrespPacket{}
	case DISCONNECT:
		pkt, err = DecodeDisconnect(payload, protoLevel...)
	case AUTH:
		pkt, err = DecodeAuth(payload)
	default:
		return nil, 0, fmt.Errorf("%w: %d", ErrInvalidPacketType, packetType)
	}

	if err != nil {
		return nil, 0, err
	}

	return pkt, totalLen, nil
}
