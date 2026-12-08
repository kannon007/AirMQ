package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
)

// MQTT 5.0 Property Identifiers (OASIS Specification)
const (
	PropPayloadFormatIndicator          byte = 0x01 // Byte
	PropMessageExpiryInterval           byte = 0x02 // Four Byte Integer
	PropContentType                     byte = 0x03 // UTF-8 String
	PropResponseTopic                   byte = 0x08 // UTF-8 String
	PropCorrelationData                 byte = 0x09 // Binary Data
	PropSubscriptionIdentifier          byte = 0x0B // Variable Byte Integer
	PropSessionExpiryInterval           byte = 0x11 // Four Byte Integer
	PropAssignedClientIdentifier        byte = 0x12 // UTF-8 String
	PropServerKeepAlive                 byte = 0x13 // Two Byte Integer
	PropAuthenticationMethod            byte = 0x15 // UTF-8 String
	PropAuthenticationData              byte = 0x16 // Binary Data
	PropRequestProblemInformation       byte = 0x17 // Byte
	PropWillDelayInterval               byte = 0x18 // Four Byte Integer
	PropRequestResponseInformation      byte = 0x19 // Byte
	PropResponseInformation             byte = 0x1A // UTF-8 String
	PropServerReference                 byte = 0x1C // UTF-8 String
	PropReasonString                    byte = 0x1F // UTF-8 String
	PropReceiveMaximum                  byte = 0x21 // Two Byte Integer
	PropTopicAliasMaximum               byte = 0x22 // Two Byte Integer
	PropTopicAlias                      byte = 0x23 // Two Byte Integer
	PropMaximumQoS                      byte = 0x24 // Byte
	PropRetainAvailable                 byte = 0x25 // Byte
	PropUserProperty                    byte = 0x26 // UTF-8 String Pair
	PropMaximumPacketSize               byte = 0x27 // Four Byte Integer
	PropWildcardSubscriptionAvailable   byte = 0x28 // Byte
	PropSubscriptionIdentifierAvailable byte = 0x29 // Byte
	PropSharedSubscriptionAvailable     byte = 0x2A // Byte
)

// WillProperties is the pseudo packet type passed to DecodePropertiesFor when
// decoding MQTT 5.0 Will Properties inside a CONNECT packet.
const WillProperties byte = 0xFF

const (
	propBitPayloadFormatIndicator          uint64 = 1 << PropPayloadFormatIndicator
	propBitMessageExpiryInterval           uint64 = 1 << PropMessageExpiryInterval
	propBitContentType                     uint64 = 1 << PropContentType
	propBitResponseTopic                   uint64 = 1 << PropResponseTopic
	propBitCorrelationData                 uint64 = 1 << PropCorrelationData
	propBitSubscriptionIdentifier          uint64 = 1 << PropSubscriptionIdentifier
	propBitSessionExpiryInterval           uint64 = 1 << PropSessionExpiryInterval
	propBitAssignedClientIdentifier        uint64 = 1 << PropAssignedClientIdentifier
	propBitServerKeepAlive                 uint64 = 1 << PropServerKeepAlive
	propBitAuthenticationMethod            uint64 = 1 << PropAuthenticationMethod
	propBitAuthenticationData              uint64 = 1 << PropAuthenticationData
	propBitRequestProblemInformation       uint64 = 1 << PropRequestProblemInformation
	propBitWillDelayInterval               uint64 = 1 << PropWillDelayInterval
	propBitRequestResponseInformation      uint64 = 1 << PropRequestResponseInformation
	propBitResponseInformation             uint64 = 1 << PropResponseInformation
	propBitServerReference                 uint64 = 1 << PropServerReference
	propBitReasonString                    uint64 = 1 << PropReasonString
	propBitReceiveMaximum                  uint64 = 1 << PropReceiveMaximum
	propBitTopicAliasMaximum               uint64 = 1 << PropTopicAliasMaximum
	propBitTopicAlias                      uint64 = 1 << PropTopicAlias
	propBitMaximumQoS                      uint64 = 1 << PropMaximumQoS
	propBitRetainAvailable                 uint64 = 1 << PropRetainAvailable
	propBitUserProperty                    uint64 = 1 << PropUserProperty
	propBitMaximumPacketSize               uint64 = 1 << PropMaximumPacketSize
	propBitWildcardSubscriptionAvailable   uint64 = 1 << PropWildcardSubscriptionAvailable
	propBitSubscriptionIdentifierAvailable uint64 = 1 << PropSubscriptionIdentifierAvailable
	propBitSharedSubscriptionAvailable     uint64 = 1 << PropSharedSubscriptionAvailable

	allKnownPropsMask = propBitPayloadFormatIndicator |
		propBitMessageExpiryInterval |
		propBitContentType |
		propBitResponseTopic |
		propBitCorrelationData |
		propBitSubscriptionIdentifier |
		propBitSessionExpiryInterval |
		propBitAssignedClientIdentifier |
		propBitServerKeepAlive |
		propBitAuthenticationMethod |
		propBitAuthenticationData |
		propBitRequestProblemInformation |
		propBitWillDelayInterval |
		propBitRequestResponseInformation |
		propBitResponseInformation |
		propBitServerReference |
		propBitReasonString |
		propBitReceiveMaximum |
		propBitTopicAliasMaximum |
		propBitTopicAlias |
		propBitMaximumQoS |
		propBitRetainAvailable |
		propBitUserProperty |
		propBitMaximumPacketSize |
		propBitWildcardSubscriptionAvailable |
		propBitSubscriptionIdentifierAvailable |
		propBitSharedSubscriptionAvailable
)

func allowedPropertiesMask(pktType byte) uint64 {
	switch pktType {
	case CONNECT:
		return propBitSessionExpiryInterval |
			propBitReceiveMaximum |
			propBitMaximumPacketSize |
			propBitTopicAliasMaximum |
			propBitRequestResponseInformation |
			propBitRequestProblemInformation |
			propBitUserProperty |
			propBitAuthenticationMethod |
			propBitAuthenticationData
	case CONNACK:
		return propBitSessionExpiryInterval |
			propBitReceiveMaximum |
			propBitMaximumQoS |
			propBitRetainAvailable |
			propBitMaximumPacketSize |
			propBitAssignedClientIdentifier |
			propBitTopicAliasMaximum |
			propBitReasonString |
			propBitUserProperty |
			propBitWildcardSubscriptionAvailable |
			propBitSubscriptionIdentifierAvailable |
			propBitSharedSubscriptionAvailable |
			propBitServerKeepAlive |
			propBitResponseInformation |
			propBitServerReference |
			propBitAuthenticationMethod |
			propBitAuthenticationData
	case PUBLISH:
		return propBitPayloadFormatIndicator |
			propBitMessageExpiryInterval |
			propBitTopicAlias |
			propBitResponseTopic |
			propBitCorrelationData |
			propBitUserProperty |
			propBitSubscriptionIdentifier |
			propBitContentType
	case WillProperties:
		return propBitWillDelayInterval |
			propBitPayloadFormatIndicator |
			propBitMessageExpiryInterval |
			propBitContentType |
			propBitResponseTopic |
			propBitCorrelationData |
			propBitUserProperty
	case PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK, UNSUBACK:
		return propBitReasonString | propBitUserProperty
	case SUBSCRIBE:
		return propBitSubscriptionIdentifier | propBitUserProperty
	case UNSUBSCRIBE:
		return propBitUserProperty
	case DISCONNECT:
		return propBitSessionExpiryInterval |
			propBitReasonString |
			propBitUserProperty |
			propBitServerReference
	case AUTH:
		return propBitAuthenticationMethod |
			propBitAuthenticationData |
			propBitReasonString |
			propBitUserProperty
	default:
		return 0
	}
}

var (
	// ErrMalformedProperty indicates an unrecognized or truncated MQTT 5.0 property.
	ErrMalformedProperty = errors.New("malformed mqtt 5.0 property")
)

// UserPropertyEntry represents a key-value user property pair.
type UserPropertyEntry struct {
	Key   string
	Value string
}

// Properties stores all MQTT 5.0 packet properties in a strongly-typed structure.
type Properties struct {
	PayloadFormatIndicator          *byte
	MessageExpiryInterval           *uint32
	ContentType                     string
	ResponseTopic                   string
	CorrelationData                 []byte
	SubscriptionIdentifier          *int
	SubscriptionIdentifiers         []int
	SessionExpiryInterval           *uint32
	AssignedClientIdentifier        string
	ServerKeepAlive                 *uint16
	AuthenticationMethod            string
	AuthenticationData              []byte
	RequestProblemInformation       *byte
	WillDelayInterval               *uint32
	RequestResponseInformation      *byte
	ResponseInformation             string
	ServerReference                 string
	ReasonString                    string
	ReceiveMaximum                  *uint16
	TopicAliasMaximum               *uint16
	TopicAlias                      *uint16
	MaximumQoS                      *byte
	RetainAvailable                 *byte
	UserProperties                  []UserPropertyEntry
	MaximumPacketSize               *uint32
	WildcardSubscriptionAvailable   *byte
	SubscriptionIdentifierAvailable *byte
	SharedSubscriptionAvailable     *byte
}

// AddUserProperty appends a user property key-value pair.
func (p *Properties) AddUserProperty(key, value string) {
	p.UserProperties = append(p.UserProperties, UserPropertyEntry{Key: key, Value: value})
}

// GetUserProperty returns the first user property value matching the key.
func (p *Properties) GetUserProperty(key string) (string, bool) {
	for _, up := range p.UserProperties {
		if up.Key == key {
			return up.Value, true
		}
	}
	return "", false
}

// IsEmpty returns true if no properties are configured.
func (p *Properties) IsEmpty() bool {
	if p == nil {
		return true
	}
	return p.PayloadFormatIndicator == nil &&
		p.MessageExpiryInterval == nil &&
		p.ContentType == "" &&
		p.ResponseTopic == "" &&
		len(p.CorrelationData) == 0 &&
		p.SubscriptionIdentifier == nil &&
		len(p.SubscriptionIdentifiers) == 0 &&
		p.SessionExpiryInterval == nil &&
		p.AssignedClientIdentifier == "" &&
		p.ServerKeepAlive == nil &&
		p.AuthenticationMethod == "" &&
		len(p.AuthenticationData) == 0 &&
		p.RequestProblemInformation == nil &&
		p.WillDelayInterval == nil &&
		p.RequestResponseInformation == nil &&
		p.ResponseInformation == "" &&
		p.ServerReference == "" &&
		p.ReasonString == "" &&
		p.ReceiveMaximum == nil &&
		p.TopicAliasMaximum == nil &&
		p.TopicAlias == nil &&
		p.MaximumQoS == nil &&
		p.RetainAvailable == nil &&
		len(p.UserProperties) == 0 &&
		p.MaximumPacketSize == nil &&
		p.WildcardSubscriptionAvailable == nil &&
		p.SubscriptionIdentifierAvailable == nil &&
		p.SharedSubscriptionAvailable == nil
}

func clonePtr[T any](v *T) *T {
	if v == nil {
		return nil
	}
	c := *v
	return &c
}

// Clone returns a deep copy of Properties.
func (p *Properties) Clone() *Properties {
	if p == nil {
		return nil
	}
	c := &Properties{
		PayloadFormatIndicator:          clonePtr(p.PayloadFormatIndicator),
		MessageExpiryInterval:           clonePtr(p.MessageExpiryInterval),
		ContentType:                     p.ContentType,
		ResponseTopic:                   p.ResponseTopic,
		SubscriptionIdentifier:          clonePtr(p.SubscriptionIdentifier),
		SessionExpiryInterval:           clonePtr(p.SessionExpiryInterval),
		AssignedClientIdentifier:        p.AssignedClientIdentifier,
		ServerKeepAlive:                 clonePtr(p.ServerKeepAlive),
		AuthenticationMethod:            p.AuthenticationMethod,
		RequestProblemInformation:       clonePtr(p.RequestProblemInformation),
		WillDelayInterval:               clonePtr(p.WillDelayInterval),
		RequestResponseInformation:      clonePtr(p.RequestResponseInformation),
		ResponseInformation:             p.ResponseInformation,
		ServerReference:                 p.ServerReference,
		ReasonString:                    p.ReasonString,
		ReceiveMaximum:                  clonePtr(p.ReceiveMaximum),
		TopicAliasMaximum:               clonePtr(p.TopicAliasMaximum),
		TopicAlias:                      clonePtr(p.TopicAlias),
		MaximumQoS:                      clonePtr(p.MaximumQoS),
		RetainAvailable:                 clonePtr(p.RetainAvailable),
		MaximumPacketSize:               clonePtr(p.MaximumPacketSize),
		WildcardSubscriptionAvailable:   clonePtr(p.WildcardSubscriptionAvailable),
		SubscriptionIdentifierAvailable: clonePtr(p.SubscriptionIdentifierAvailable),
		SharedSubscriptionAvailable:     clonePtr(p.SharedSubscriptionAvailable),
	}
	if len(p.CorrelationData) > 0 {
		c.CorrelationData = append([]byte(nil), p.CorrelationData...)
	}
	if len(p.SubscriptionIdentifiers) > 0 {
		c.SubscriptionIdentifiers = append([]int(nil), p.SubscriptionIdentifiers...)
	}
	if len(p.AuthenticationData) > 0 {
		c.AuthenticationData = append([]byte(nil), p.AuthenticationData...)
	}
	if len(p.UserProperties) > 0 {
		c.UserProperties = append([]UserPropertyEntry(nil), p.UserProperties...)
	}
	return c
}

// CloneForForward returns a deep copy containing only forwardable PUBLISH
// application properties (PayloadFormatIndicator, MessageExpiryInterval,
// ContentType, ResponseTopic, CorrelationData, UserProperties), stripping all
// non-forwardable control properties.
func (p *Properties) CloneForForward() *Properties {
	if p == nil {
		return nil
	}
	c := &Properties{
		PayloadFormatIndicator: clonePtr(p.PayloadFormatIndicator),
		MessageExpiryInterval:  clonePtr(p.MessageExpiryInterval),
		ContentType:            p.ContentType,
		ResponseTopic:          p.ResponseTopic,
	}
	if len(p.CorrelationData) > 0 {
		c.CorrelationData = append([]byte(nil), p.CorrelationData...)
	}
	if len(p.UserProperties) > 0 {
		c.UserProperties = append([]UserPropertyEntry(nil), p.UserProperties...)
	}
	return c
}

// EncodePropertiesChecked serializes MQTT 5.0 properties into [Property Length (varbyte)][Property Body],
// returning an error if any string/binary property exceeds MaxFieldLength, any subscription
// identifier is invalid, or the encoded property length exceeds MaxRemainingLength.
func EncodePropertiesChecked(p *Properties) ([]byte, error) {
	if p == nil || p.IsEmpty() {
		return []byte{0x00}, nil
	}

	var raw []byte
	var err error

	if p.PayloadFormatIndicator != nil {
		raw = append(raw, PropPayloadFormatIndicator, *p.PayloadFormatIndicator)
	}
	if p.MessageExpiryInterval != nil {
		raw = append(raw, PropMessageExpiryInterval)
		raw = binary.BigEndian.AppendUint32(raw, *p.MessageExpiryInterval)
	}
	if p.ContentType != "" {
		raw = append(raw, PropContentType)
		if raw, err = appendStringChecked(raw, p.ContentType, "content_type"); err != nil {
			return nil, err
		}
	}
	if p.ResponseTopic != "" {
		raw = append(raw, PropResponseTopic)
		if raw, err = appendStringChecked(raw, p.ResponseTopic, "response_topic"); err != nil {
			return nil, err
		}
	}
	if len(p.CorrelationData) > 0 {
		raw = append(raw, PropCorrelationData)
		if raw, err = appendBinaryDataChecked(raw, p.CorrelationData, "correlation_data"); err != nil {
			return nil, err
		}
	}
	if len(p.SubscriptionIdentifiers) > 0 {
		for _, sid := range p.SubscriptionIdentifiers {
			if sid <= 0 {
				return nil, fmt.Errorf("%w: subscription identifier must be positive", ErrProtocolViolation)
			}
			raw = append(raw, PropSubscriptionIdentifier)
			var vb [4]byte
			vbl, err := EncodeRemainingLengthChecked(sid, vb[:])
			if err != nil {
				return nil, err
			}
			raw = append(raw, vb[:vbl]...)
		}
	} else if p.SubscriptionIdentifier != nil {
		sid := *p.SubscriptionIdentifier
		if sid <= 0 {
			return nil, fmt.Errorf("%w: subscription identifier must be positive", ErrProtocolViolation)
		}
		raw = append(raw, PropSubscriptionIdentifier)
		var vb [4]byte
		vbl, err := EncodeRemainingLengthChecked(sid, vb[:])
		if err != nil {
			return nil, err
		}
		raw = append(raw, vb[:vbl]...)
	}
	if p.SessionExpiryInterval != nil {
		raw = append(raw, PropSessionExpiryInterval)
		raw = binary.BigEndian.AppendUint32(raw, *p.SessionExpiryInterval)
	}
	if p.AssignedClientIdentifier != "" {
		raw = append(raw, PropAssignedClientIdentifier)
		if raw, err = appendStringChecked(raw, p.AssignedClientIdentifier, "assigned_client_identifier"); err != nil {
			return nil, err
		}
	}
	if p.ServerKeepAlive != nil {
		raw = append(raw, PropServerKeepAlive)
		raw = binary.BigEndian.AppendUint16(raw, *p.ServerKeepAlive)
	}
	if p.AuthenticationMethod != "" {
		raw = append(raw, PropAuthenticationMethod)
		if raw, err = appendStringChecked(raw, p.AuthenticationMethod, "authentication_method"); err != nil {
			return nil, err
		}
	}
	if len(p.AuthenticationData) > 0 {
		raw = append(raw, PropAuthenticationData)
		if raw, err = appendBinaryDataChecked(raw, p.AuthenticationData, "authentication_data"); err != nil {
			return nil, err
		}
	}
	if p.RequestProblemInformation != nil {
		raw = append(raw, PropRequestProblemInformation, *p.RequestProblemInformation)
	}
	if p.WillDelayInterval != nil {
		raw = append(raw, PropWillDelayInterval)
		raw = binary.BigEndian.AppendUint32(raw, *p.WillDelayInterval)
	}
	if p.RequestResponseInformation != nil {
		raw = append(raw, PropRequestResponseInformation, *p.RequestResponseInformation)
	}
	if p.ResponseInformation != "" {
		raw = append(raw, PropResponseInformation)
		if raw, err = appendStringChecked(raw, p.ResponseInformation, "response_information"); err != nil {
			return nil, err
		}
	}
	if p.ServerReference != "" {
		raw = append(raw, PropServerReference)
		if raw, err = appendStringChecked(raw, p.ServerReference, "server_reference"); err != nil {
			return nil, err
		}
	}
	if p.ReasonString != "" {
		raw = append(raw, PropReasonString)
		if raw, err = appendStringChecked(raw, p.ReasonString, "reason_string"); err != nil {
			return nil, err
		}
	}
	if p.ReceiveMaximum != nil {
		raw = append(raw, PropReceiveMaximum)
		raw = binary.BigEndian.AppendUint16(raw, *p.ReceiveMaximum)
	}
	if p.TopicAliasMaximum != nil {
		raw = append(raw, PropTopicAliasMaximum)
		raw = binary.BigEndian.AppendUint16(raw, *p.TopicAliasMaximum)
	}
	if p.TopicAlias != nil {
		raw = append(raw, PropTopicAlias)
		raw = binary.BigEndian.AppendUint16(raw, *p.TopicAlias)
	}
	if p.MaximumQoS != nil {
		raw = append(raw, PropMaximumQoS, *p.MaximumQoS)
	}
	if p.RetainAvailable != nil {
		raw = append(raw, PropRetainAvailable, *p.RetainAvailable)
	}
	for _, up := range p.UserProperties {
		raw = append(raw, PropUserProperty)
		if raw, err = appendStringChecked(raw, up.Key, "user_property_key"); err != nil {
			return nil, err
		}
		if raw, err = appendStringChecked(raw, up.Value, "user_property_value"); err != nil {
			return nil, err
		}
	}
	if p.MaximumPacketSize != nil {
		raw = append(raw, PropMaximumPacketSize)
		raw = binary.BigEndian.AppendUint32(raw, *p.MaximumPacketSize)
	}
	if p.WildcardSubscriptionAvailable != nil {
		raw = append(raw, PropWildcardSubscriptionAvailable, *p.WildcardSubscriptionAvailable)
	}
	if p.SubscriptionIdentifierAvailable != nil {
		raw = append(raw, PropSubscriptionIdentifierAvailable, *p.SubscriptionIdentifierAvailable)
	}
	if p.SharedSubscriptionAvailable != nil {
		raw = append(raw, PropSharedSubscriptionAvailable, *p.SharedSubscriptionAvailable)
	}

	propLen := len(raw)
	var lenBuf [4]byte
	lenBytes, err := EncodeRemainingLengthChecked(propLen, lenBuf[:])
	if err != nil {
		return nil, err
	}

	res := make([]byte, lenBytes+propLen)
	copy(res, lenBuf[:lenBytes])
	copy(res[lenBytes:], raw)
	return res, nil
}

// EncodeProperties serializes MQTT 5.0 properties into [Property Length (varbyte)][Property Body].
// If p is nil, empty, or invalid, returns []byte{0x00} representing 0 property length.
func EncodeProperties(p *Properties) []byte {
	res, err := EncodePropertiesChecked(p)
	if err != nil {
		return []byte{0x00}
	}
	return res
}

// DecodeProperties parses MQTT 5.0 properties from data without packet-type scoping.
// Returns the Properties structure, number of bytes consumed (length header + body), and error.
func DecodeProperties(data []byte) (*Properties, int, error) {
	return DecodePropertiesFor(data, 0)
}

// DecodePropertiesFor parses MQTT 5.0 properties from data enforcing per-packet-type
// allowed property whitelists (when pktType != 0), single-occurrence uniqueness via a
// seenMask bitmask, strict 0/1 boolean validation, and wildcard-free ResponseTopic.
func DecodePropertiesFor(data []byte, pktType byte) (*Properties, int, error) {
	if len(data) == 0 {
		return nil, 0, nil
	}

	propLen, lenBytes, err := DecodeRemainingLength(data)
	if err != nil {
		return nil, 0, err
	}

	if propLen == 0 {
		return &Properties{}, lenBytes, nil
	}

	totalConsumed := lenBytes + propLen
	if len(data) < totalConsumed {
		return nil, 0, ErrIncompletePacket
	}

	var allowedMask uint64
	if pktType != 0 {
		allowedMask = allowedPropertiesMask(pktType)
	}

	raw := data[lenBytes:totalConsumed]
	props := &Properties{}
	var seenMask uint64
	offset := 0

	for offset < len(raw) {
		propID := raw[offset]
		offset++

		if propID >= 64 || (allKnownPropsMask&(uint64(1)<<propID)) == 0 {
			return nil, 0, ErrMalformedProperty
		}
		bit := uint64(1) << propID
		if pktType != 0 && (allowedMask&bit) == 0 {
			return nil, 0, ErrProtocolViolation
		}
		if propID != PropUserProperty && !(propID == PropSubscriptionIdentifier && (pktType == PUBLISH || pktType == 0)) {
			if (seenMask & bit) != 0 {
				return nil, 0, ErrProtocolViolation
			}
		}
		seenMask |= bit

		switch propID {
		case PropPayloadFormatIndicator:
			if offset >= len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			b := raw[offset]
			if b > 1 {
				return nil, 0, ErrProtocolViolation
			}
			props.PayloadFormatIndicator = &b
			offset++

		case PropMessageExpiryInterval:
			if offset+4 > len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			v := binary.BigEndian.Uint32(raw[offset:])
			props.MessageExpiryInterval = &v
			offset += 4

		case PropContentType:
			s, consumed, err := readString(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			props.ContentType = s
			offset += consumed

		case PropResponseTopic:
			s, consumed, err := readString(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			if strings.ContainsAny(s, "+#") {
				return nil, 0, ErrProtocolViolation
			}
			props.ResponseTopic = s
			offset += consumed

		case PropCorrelationData:
			b, consumed, err := readBinaryData(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			props.CorrelationData = b
			offset += consumed

		case PropSubscriptionIdentifier:
			sid, consumed, err := DecodeRemainingLength(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			if sid == 0 {
				return nil, 0, ErrProtocolViolation
			}
			props.SubscriptionIdentifiers = append(props.SubscriptionIdentifiers, sid)
			if props.SubscriptionIdentifier == nil {
				sidCopy := sid
				props.SubscriptionIdentifier = &sidCopy
			}
			offset += consumed

		case PropSessionExpiryInterval:
			if offset+4 > len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			v := binary.BigEndian.Uint32(raw[offset:])
			props.SessionExpiryInterval = &v
			offset += 4

		case PropAssignedClientIdentifier:
			s, consumed, err := readString(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			props.AssignedClientIdentifier = s
			offset += consumed

		case PropServerKeepAlive:
			if offset+2 > len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			v := binary.BigEndian.Uint16(raw[offset:])
			props.ServerKeepAlive = &v
			offset += 2

		case PropAuthenticationMethod:
			s, consumed, err := readString(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			props.AuthenticationMethod = s
			offset += consumed

		case PropAuthenticationData:
			b, consumed, err := readBinaryData(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			props.AuthenticationData = b
			offset += consumed

		case PropRequestProblemInformation:
			if offset >= len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			b := raw[offset]
			if b > 1 {
				return nil, 0, ErrProtocolViolation
			}
			props.RequestProblemInformation = &b
			offset++

		case PropWillDelayInterval:
			if offset+4 > len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			v := binary.BigEndian.Uint32(raw[offset:])
			props.WillDelayInterval = &v
			offset += 4

		case PropRequestResponseInformation:
			if offset >= len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			b := raw[offset]
			if b > 1 {
				return nil, 0, ErrProtocolViolation
			}
			props.RequestResponseInformation = &b
			offset++

		case PropResponseInformation:
			s, consumed, err := readString(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			props.ResponseInformation = s
			offset += consumed

		case PropServerReference:
			s, consumed, err := readString(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			props.ServerReference = s
			offset += consumed

		case PropReasonString:
			s, consumed, err := readString(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			props.ReasonString = s
			offset += consumed

		case PropReceiveMaximum:
			if offset+2 > len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			v := binary.BigEndian.Uint16(raw[offset:])
			props.ReceiveMaximum = &v
			offset += 2

		case PropTopicAliasMaximum:
			if offset+2 > len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			v := binary.BigEndian.Uint16(raw[offset:])
			props.TopicAliasMaximum = &v
			offset += 2

		case PropTopicAlias:
			if offset+2 > len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			v := binary.BigEndian.Uint16(raw[offset:])
			props.TopicAlias = &v
			offset += 2

		case PropMaximumQoS:
			if offset >= len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			b := raw[offset]
			if b > 1 {
				return nil, 0, ErrProtocolViolation
			}
			props.MaximumQoS = &b
			offset++

		case PropRetainAvailable:
			if offset >= len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			b := raw[offset]
			if b > 1 {
				return nil, 0, ErrProtocolViolation
			}
			props.RetainAvailable = &b
			offset++

		case PropUserProperty:
			key, klen, err := readString(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			offset += klen
			val, vlen, err := readString(raw[offset:])
			if err != nil {
				return nil, 0, err
			}
			offset += vlen
			props.AddUserProperty(key, val)

		case PropMaximumPacketSize:
			if offset+4 > len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			v := binary.BigEndian.Uint32(raw[offset:])
			props.MaximumPacketSize = &v
			offset += 4

		case PropWildcardSubscriptionAvailable:
			if offset >= len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			b := raw[offset]
			if b > 1 {
				return nil, 0, ErrProtocolViolation
			}
			props.WildcardSubscriptionAvailable = &b
			offset++

		case PropSubscriptionIdentifierAvailable:
			if offset >= len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			b := raw[offset]
			if b > 1 {
				return nil, 0, ErrProtocolViolation
			}
			props.SubscriptionIdentifierAvailable = &b
			offset++

		case PropSharedSubscriptionAvailable:
			if offset >= len(raw) {
				return nil, 0, ErrMalformedProperty
			}
			b := raw[offset]
			if b > 1 {
				return nil, 0, ErrProtocolViolation
			}
			props.SharedSubscriptionAvailable = &b
			offset++

		default:
			// Ignore unrecognized property or return error
			return nil, 0, ErrMalformedProperty
		}
	}

	return props, totalConsumed, nil
}

func appendStringChecked(dst []byte, s string, field string) ([]byte, error) {
	if err := checkFieldLen(len(s), field); err != nil {
		return nil, err
	}
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(s)))
	dst = append(dst, s...)
	return dst, nil
}

func appendBinaryDataChecked(dst []byte, b []byte, field string) ([]byte, error) {
	if err := checkFieldLen(len(b), field); err != nil {
		return nil, err
	}
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(b)))
	dst = append(dst, b...)
	return dst, nil
}

func readString(data []byte) (string, int, error) {
	if len(data) < 2 {
		return "", 0, ErrIncompletePacket
	}
	strLen := int(binary.BigEndian.Uint16(data))
	if len(data) < 2+strLen {
		return "", 0, ErrIncompletePacket
	}
	s := string(data[2 : 2+strLen])
	if !isValidMQTTString(s) {
		return "", 0, ErrProtocolViolation
	}
	return s, 2 + strLen, nil
}

func readBinaryData(data []byte) ([]byte, int, error) {
	if len(data) < 2 {
		return nil, 0, ErrIncompletePacket
	}
	dataLen := int(binary.BigEndian.Uint16(data))
	if len(data) < 2+dataLen {
		return nil, 0, ErrIncompletePacket
	}
	b := make([]byte, dataLen)
	copy(b, data[2:2+dataLen])
	return b, 2 + dataLen, nil
}
