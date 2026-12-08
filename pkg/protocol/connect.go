package protocol

import (
	"encoding/binary"
	"errors"
)

// Common CONNECT validation errors.
var (
	// ErrUnsupportedProtocolVersion indicates an unsupported MQTT protocol level for the given protocol name.
	ErrUnsupportedProtocolVersion = errors.New("unsupported protocol version")
)

// MQTT 3.1.1 CONNACK Return Codes.
const (
	CodeAccepted                    byte = 0
	CodeUnacceptableProtocolVersion byte = 1
	CodeIdentifierRejected          byte = 2
	CodeServerUnavailable           byte = 3
	CodeBadUsernameOrPassword       byte = 4
	CodeNotAuthorized               byte = 5
)

// ConnectPacket represents an MQTT CONNECT packet (MQTT 3.1.1 and MQTT 5.0).
type ConnectPacket struct {
	ProtocolName   string
	ProtocolLevel  byte
	CleanSession   bool // In MQTT 5.0: CleanStart
	CleanStart     bool // Alias for CleanSession in MQTT 5.0
	WillFlag       bool
	WillQoS        byte
	WillRetain     bool
	PasswordFlag   bool
	UsernameFlag   bool
	KeepAlive      uint16
	Properties     *Properties // MQTT 5.0 Properties
	ClientID       string
	WillProperties *Properties // MQTT 5.0 Will Properties
	WillTopic      string
	WillMessage    []byte
	Username       string
	Password       []byte
}

// Type returns the CONNECT control packet type identifier.
func (p *ConnectPacket) Type() byte {
	return CONNECT
}

// Encode serializes a CONNECT packet into wire format (supports MQTT 3.1.1 and MQTT 5.0).
func (p *ConnectPacket) Encode() ([]byte, error) {
	protoName := p.ProtocolName
	if protoName == "" {
		protoName = "MQTT"
	}
	if err := checkFieldLen(len(protoName), "protocol_name"); err != nil {
		return nil, err
	}
	if err := checkFieldLen(len(p.ClientID), "client_id"); err != nil {
		return nil, err
	}

	protoLevel := p.ProtocolLevel
	if protoLevel == 0 {
		protoLevel = V311
	}

	var varHeader []byte
	varHeader = binary.BigEndian.AppendUint16(varHeader, uint16(len(protoName)))
	varHeader = append(varHeader, protoName...)
	varHeader = append(varHeader, protoLevel)

	var flags byte
	if p.Username != "" || p.UsernameFlag {
		flags |= 0x80
	}
	if len(p.Password) > 0 || p.PasswordFlag {
		flags |= 0x40
	}
	if p.WillRetain {
		flags |= 0x20
	}
	flags |= (p.WillQoS & 0x03) << 3
	if p.WillFlag {
		flags |= 0x04
	}
	if p.CleanSession || p.CleanStart {
		flags |= 0x02
	}
	varHeader = append(varHeader, flags)
	varHeader = binary.BigEndian.AppendUint16(varHeader, p.KeepAlive)

	if protoLevel == V50 {
		propBytes, err := EncodePropertiesChecked(p.Properties)
		if err != nil {
			return nil, err
		}
		varHeader = append(varHeader, propBytes...)
	}

	var payload []byte
	payload = binary.BigEndian.AppendUint16(payload, uint16(len(p.ClientID)))
	payload = append(payload, p.ClientID...)

	if p.WillFlag {
		if protoLevel == V50 {
			willPropBytes, err := EncodePropertiesChecked(p.WillProperties)
			if err != nil {
				return nil, err
			}
			payload = append(payload, willPropBytes...)
		}
		if err := checkFieldLen(len(p.WillTopic), "will_topic"); err != nil {
			return nil, err
		}
		if err := checkFieldLen(len(p.WillMessage), "will_message"); err != nil {
			return nil, err
		}
		payload = binary.BigEndian.AppendUint16(payload, uint16(len(p.WillTopic)))
		payload = append(payload, p.WillTopic...)
		payload = binary.BigEndian.AppendUint16(payload, uint16(len(p.WillMessage)))
		payload = append(payload, p.WillMessage...)
	}

	if p.Username != "" || p.UsernameFlag {
		if err := checkFieldLen(len(p.Username), "username"); err != nil {
			return nil, err
		}
		payload = binary.BigEndian.AppendUint16(payload, uint16(len(p.Username)))
		payload = append(payload, p.Username...)
	}

	if len(p.Password) > 0 || p.PasswordFlag {
		if err := checkFieldLen(len(p.Password), "password"); err != nil {
			return nil, err
		}
		payload = binary.BigEndian.AppendUint16(payload, uint16(len(p.Password)))
		payload = append(payload, p.Password...)
	}

	remLen := len(varHeader) + len(payload)
	var varByteBuf [4]byte
	varByteLen, err := EncodeRemainingLengthChecked(remLen, varByteBuf[:])
	if err != nil {
		return nil, err
	}

	totalLen := 1 + varByteLen + remLen
	buf := make([]byte, totalLen)
	buf[0] = CONNECT << 4
	copy(buf[1:], varByteBuf[:varByteLen])

	offset := 1 + varByteLen
	copy(buf[offset:], varHeader)
	offset += len(varHeader)
	copy(buf[offset:], payload)

	return buf, nil
}

// DecodeConnect decodes a CONNECT packet payload (excluding fixed header).
func DecodeConnect(payload []byte) (*ConnectPacket, error) {
	if len(payload) < 10 {
		return nil, ErrIncompletePacket
	}

	offset := 0
	protoLen := int(binary.BigEndian.Uint16(payload[offset:]))
	offset += 2
	if offset+protoLen > len(payload) {
		return nil, ErrIncompletePacket
	}
	protoName := string(payload[offset : offset+protoLen])
	offset += protoLen

	if protoName != "MQTT" && protoName != "MQIsdp" {
		return nil, ErrProtocolViolation
	}

	if offset >= len(payload) {
		return nil, ErrIncompletePacket
	}
	protoLevel := payload[offset]
	offset++

	if (protoName == "MQTT" && protoLevel != V311 && protoLevel != V50) ||
		(protoName == "MQIsdp" && protoLevel != V31) {
		return nil, ErrUnsupportedProtocolVersion
	}

	if offset >= len(payload) {
		return nil, ErrIncompletePacket
	}
	connectFlags := payload[offset]
	offset++

	if (connectFlags & 0x01) != 0 {
		return nil, ErrProtocolViolation
	}

	cleanSession := (connectFlags & 0x02) != 0
	willFlag := (connectFlags & 0x04) != 0
	willQoS := (connectFlags >> 3) & 0x03
	willRetain := (connectFlags & 0x20) != 0
	passwordFlag := (connectFlags & 0x40) != 0
	usernameFlag := (connectFlags & 0x80) != 0

	if !willFlag && (willQoS != 0 || willRetain) {
		return nil, ErrProtocolViolation
	}
	if willFlag && willQoS > QoS2 {
		return nil, ErrProtocolViolation
	}
	if (protoLevel == V311 || protoLevel == V31) && !usernameFlag && passwordFlag {
		return nil, ErrProtocolViolation
	}

	if offset+2 > len(payload) {
		return nil, ErrIncompletePacket
	}
	keepAlive := binary.BigEndian.Uint16(payload[offset:])
	offset += 2

	var connectProps *Properties
	if protoLevel == V50 {
		props, consumed, err := DecodePropertiesFor(payload[offset:], CONNECT)
		if err != nil {
			return nil, err
		}
		if props != nil {
			if (props.ReceiveMaximum != nil && *props.ReceiveMaximum == 0) ||
				(props.MaximumPacketSize != nil && *props.MaximumPacketSize == 0) {
				return nil, ErrProtocolViolation
			}
		}
		connectProps = props
		offset += consumed
	}

	// Decode ClientID
	if offset+2 > len(payload) {
		return nil, ErrIncompletePacket
	}
	clientIDLen := int(binary.BigEndian.Uint16(payload[offset:]))
	offset += 2
	if offset+clientIDLen > len(payload) {
		return nil, ErrIncompletePacket
	}
	clientID := string(payload[offset : offset+clientIDLen])
	if !isValidMQTTString(clientID) {
		return nil, ErrProtocolViolation
	}
	offset += clientIDLen

	var willProperties *Properties
	var willTopic string
	var willMessage []byte
	if willFlag {
		if protoLevel == V50 {
			wProps, consumed, err := DecodePropertiesFor(payload[offset:], WillProperties)
			if err != nil {
				return nil, err
			}
			willProperties = wProps
			offset += consumed
		}

		if offset+2 > len(payload) {
			return nil, ErrIncompletePacket
		}
		wtLen := int(binary.BigEndian.Uint16(payload[offset:]))
		offset += 2
		if offset+wtLen > len(payload) {
			return nil, ErrIncompletePacket
		}
		willTopic = string(payload[offset : offset+wtLen])
		if !ValidatePublishTopic(willTopic) {
			return nil, ErrProtocolViolation
		}
		offset += wtLen

		if offset+2 > len(payload) {
			return nil, ErrIncompletePacket
		}
		wmLen := int(binary.BigEndian.Uint16(payload[offset:]))
		offset += 2
		if offset+wmLen > len(payload) {
			return nil, ErrIncompletePacket
		}
		willMessage = append([]byte(nil), payload[offset:offset+wmLen]...)
		offset += wmLen
	}

	var username string
	if usernameFlag {
		if offset+2 > len(payload) {
			return nil, ErrIncompletePacket
		}
		unLen := int(binary.BigEndian.Uint16(payload[offset:]))
		offset += 2
		if offset+unLen > len(payload) {
			return nil, ErrIncompletePacket
		}
		username = string(payload[offset : offset+unLen])
		if !isValidMQTTString(username) {
			return nil, ErrProtocolViolation
		}
		offset += unLen
	}

	var password []byte
	if passwordFlag {
		if offset+2 > len(payload) {
			return nil, ErrIncompletePacket
		}
		pwLen := int(binary.BigEndian.Uint16(payload[offset:]))
		offset += 2
		if offset+pwLen > len(payload) {
			return nil, ErrIncompletePacket
		}
		password = append([]byte(nil), payload[offset:offset+pwLen]...)
		offset += pwLen
	}

	if offset != len(payload) {
		return nil, ErrProtocolViolation
	}

	return &ConnectPacket{
		ProtocolName:   protoName,
		ProtocolLevel:  protoLevel,
		CleanSession:   cleanSession,
		CleanStart:     cleanSession,
		WillFlag:       willFlag,
		WillQoS:        willQoS,
		WillRetain:     willRetain,
		PasswordFlag:   passwordFlag,
		UsernameFlag:   usernameFlag,
		KeepAlive:      keepAlive,
		Properties:     connectProps,
		ClientID:       clientID,
		WillProperties: willProperties,
		WillTopic:      willTopic,
		WillMessage:    willMessage,
		Username:       username,
		Password:       password,
	}, nil
}

// ConnackPacket represents an MQTT CONNACK packet (MQTT 3.1.1 and MQTT 5.0).
type ConnackPacket struct {
	ProtocolLevel  byte
	SessionPresent bool
	ReturnCode     byte        // In MQTT 3.1.1: ReturnCode; in MQTT 5.0: ReasonCode
	ReasonCode     byte        // Alias for ReturnCode in MQTT 5.0
	Properties     *Properties // MQTT 5.0 Properties
}

// Type returns the CONNACK control packet type identifier.
func (p *ConnackPacket) Type() byte {
	return CONNACK
}

// Encode serializes a CONNACK packet into wire format.
func (p *ConnackPacket) Encode() ([]byte, error) {
	isV5 := p.ProtocolLevel == V50 || (p.ProtocolLevel == 0 && p.Properties != nil && !p.Properties.IsEmpty())

	if isV5 {
		code := p.ReasonCode
		if code == 0 && p.ReturnCode != 0 {
			code = mapV3ReturnCodeToV5(p.ReturnCode)
		}
		var sessFlag byte
		if p.SessionPresent && code == 0 {
			sessFlag = 1
		}

		// MQTT 5.0 CONNACK with Properties
		propBytes, err := EncodePropertiesChecked(p.Properties)
		if err != nil {
			return nil, err
		}
		remLen := 2 + len(propBytes)

		var varByteBuf [4]byte
		varByteLen, err := EncodeRemainingLengthChecked(remLen, varByteBuf[:])
		if err != nil {
			return nil, err
		}

		totalLen := 1 + varByteLen + remLen
		buf := make([]byte, totalLen)
		buf[0] = CONNACK << 4
		copy(buf[1:], varByteBuf[:varByteLen])

		offset := 1 + varByteLen
		buf[offset] = sessFlag
		offset++
		buf[offset] = code
		offset++
		copy(buf[offset:], propBytes)

		return buf, nil
	}

	// Standard MQTT 3.1.1 4-byte CONNACK
	code := p.ReturnCode
	if code == 0 && p.ReasonCode != 0 {
		code = p.ReasonCode
	}
	if code > CodeNotAuthorized {
		code = mapV5ReasonCodeToV3(code)
	}
	var sessFlag byte
	if p.SessionPresent && code == 0 {
		sessFlag = 1
	}
	return []byte{CONNACK << 4, 2, sessFlag, code}, nil
}

func mapV3ReturnCodeToV5(code byte) byte {
	switch code {
	case CodeAccepted:
		return ReasonSuccess
	case CodeUnacceptableProtocolVersion:
		return ReasonUnsupportedProtocolVersion
	case CodeIdentifierRejected:
		return ReasonClientIdentifierNotValid
	case CodeServerUnavailable:
		return ReasonServerUnavailable
	case CodeBadUsernameOrPassword:
		return ReasonBadUserOrPassword
	case CodeNotAuthorized:
		return ReasonNotAuthorized
	default:
		if code >= 0x80 {
			return code
		}
		return ReasonUnspecifiedError
	}
}

func mapV5ReasonCodeToV3(code byte) byte {
	switch code {
	case ReasonNotAuthorized:
		return CodeNotAuthorized
	case ReasonBadUserOrPassword:
		return CodeBadUsernameOrPassword
	case ReasonClientIdentifierNotValid:
		return CodeIdentifierRejected
	case ReasonUnsupportedProtocolVersion:
		return CodeUnacceptableProtocolVersion
	default:
		return CodeServerUnavailable
	}
}

// DecodeConnack parses a CONNACK packet from payload (excluding fixed header).
func DecodeConnack(payload []byte) (*ConnackPacket, error) {
	if len(payload) < 2 {
		return nil, ErrIncompletePacket
	}

	sessPresent := (payload[0] & 0x01) != 0
	code := payload[1]

	var props *Properties
	protoLevel := V311
	if len(payload) > 2 {
		protoLevel = V50
		p, consumed, err := DecodePropertiesFor(payload[2:], CONNACK)
		if err != nil {
			return nil, err
		}
		if 2+consumed != len(payload) {
			return nil, ErrProtocolViolation
		}
		props = p
	}

	return &ConnackPacket{
		ProtocolLevel:  protoLevel,
		SessionPresent: sessPresent,
		ReturnCode:     code,
		ReasonCode:     code,
		Properties:     props,
	}, nil
}
