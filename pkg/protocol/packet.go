package protocol

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// MaxRemainingLength is the maximum value representable by an MQTT variable byte integer (256 MiB - 1).
const MaxRemainingLength = 268435455

// MaxFieldLength is the maximum length of a two-byte length-prefixed MQTT UTF-8 string or binary field.
const MaxFieldLength = 65535

// MQTT Control Packet Types defined by the MQTT specification.
const (
	CONNECT     byte = 1  // Client request to connect to Server
	CONNACK     byte = 2  // Connect acknowledgment
	PUBLISH     byte = 3  // Publish message
	PUBACK      byte = 4  // Publish acknowledgment (QoS 1)
	PUBREC      byte = 5  // Publish received (QoS 2, part 1)
	PUBREL      byte = 6  // Publish release (QoS 2, part 2)
	PUBCOMP     byte = 7  // Publish complete (QoS 2, part 3)
	SUBSCRIBE   byte = 8  // Subscribe request
	SUBACK      byte = 9  // Subscribe acknowledgment
	UNSUBSCRIBE byte = 10 // Unsubscribe request
	UNSUBACK    byte = 11 // Unsubscribe acknowledgment
	PINGREQ     byte = 12 // PING request
	PINGRESP    byte = 13 // PING response
	DISCONNECT  byte = 14 // Disconnect notification
	AUTH        byte = 15 // Authentication exchange (MQTT 5.0)
)

// QoS Levels supported by MQTT.
const (
	QoS0 byte = 0 // At most once delivery
	QoS1 byte = 1 // At least once delivery
	QoS2 byte = 2 // Exactly once delivery
)

// Protocol Versions supported by this package.
const (
	V31  byte = 3 // MQTT 3.1 (MQIsdp)
	V311 byte = 4 // MQTT 3.1.1
	V50  byte = 5 // MQTT 5.0
)

// Common Protocol Errors returned during packet encoding and decoding.
var (
	ErrIncompletePacket   = errors.New("incomplete packet data")
	ErrMalformedRemaining = errors.New("malformed remaining length")
	ErrProtocolViolation  = errors.New("mqtt protocol violation")
	ErrInvalidPacketType  = errors.New("invalid packet type")
	ErrPacketTooLarge     = errors.New("packet exceeds maximum allowed size")
)

func isValidMQTTString(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, '\x00')
}

// ValidatePublishTopic verifies that a topic name meets MQTT specification:
// - Non-empty
// - Valid UTF-8
// - No wildcard characters ('+' or '#')
// - No null character ('\u0000')
func ValidatePublishTopic(topic string) bool {
	if len(topic) == 0 || !utf8.ValidString(topic) {
		return false
	}
	if strings.ContainsAny(topic, "+#\x00") {
		return false
	}
	return true
}

// ValidateTopicFilter verifies that a subscription topic filter meets MQTT specification:
// - Non-empty
// - Valid UTF-8
// - No null character ('\u0000')
// - Valid wildcard placements for '#' and '+'
// - Supports $share/{group}/{topic}
func ValidateTopicFilter(filter string) bool {
	return ValidateSubscribeTopic(filter)
}

// Packet is the generic interface implemented by all MQTT packet types.
type Packet interface {
	// Type returns the 4-bit MQTT control packet type identifier.
	Type() byte
	// Encode serializes the packet into MQTT wire format.
	Encode() ([]byte, error)
}

// DecodeRemainingLength parses the MQTT variable byte integer (1-4 bytes).
// Returns the remaining length, number of bytes consumed, and any error.
func DecodeRemainingLength(buf []byte) (int, int, error) {
	var multiplier int = 1
	var value int = 0
	var offset int = 0

	for {
		if offset >= len(buf) {
			return 0, 0, ErrIncompletePacket
		}
		digit := buf[offset]
		if offset > 0 && digit == 0 {
			return 0, 0, ErrProtocolViolation
		}
		offset++
		value += int(digit&127) * multiplier
		if multiplier > 128*128*128 {
			return 0, 0, ErrMalformedRemaining
		}
		multiplier *= 128
		if (digit & 128) == 0 {
			break
		}
	}
	return value, offset, nil
}

// EncodeRemainingLengthChecked serializes length into MQTT variable byte format in dst,
// returning an error if length is negative, exceeds MaxRemainingLength, or dst is too small.
func EncodeRemainingLengthChecked(length int, dst []byte) (int, error) {
	if length < 0 {
		return 0, ErrMalformedRemaining
	}
	if length > MaxRemainingLength {
		return 0, fmt.Errorf("%w: remaining length %d exceeds %d", ErrPacketTooLarge, length, MaxRemainingLength)
	}
	var offset int
	for {
		if offset >= len(dst) {
			return 0, ErrIncompletePacket
		}
		digit := byte(length % 128)
		length /= 128
		if length > 0 {
			digit |= 0x80
		}
		dst[offset] = digit
		offset++
		if length == 0 {
			break
		}
	}
	return offset, nil
}

// EncodeRemainingLength serializes a length into MQTT variable byte format.
// If length is out of range [0, MaxRemainingLength] or dst is too small, it returns 0 without panicking.
func EncodeRemainingLength(length int, dst []byte) int {
	n, err := EncodeRemainingLengthChecked(length, dst)
	if err != nil {
		return 0
	}
	return n
}

func checkFieldLen(n int, name string) error {
	if n > MaxFieldLength {
		return fmt.Errorf("%w: %s length %d exceeds %d", ErrPacketTooLarge, name, n, MaxFieldLength)
	}
	return nil
}
