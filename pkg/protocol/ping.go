package protocol

// PingreqPacket represents a PINGREQ packet.
type PingreqPacket struct{}

// Type returns the PINGREQ control packet type identifier.
func (p *PingreqPacket) Type() byte { return PINGREQ }

// Encode serializes a PINGREQ packet into wire format.
func (p *PingreqPacket) Encode() ([]byte, error) {
	return []byte{PINGREQ << 4, 0}, nil
}

// PingrespPacket represents a PINGRESP packet.
type PingrespPacket struct{}

// Type returns the PINGRESP control packet type identifier.
func (p *PingrespPacket) Type() byte { return PINGRESP }

// Encode serializes a PINGRESP packet into wire format.
func (p *PingrespPacket) Encode() ([]byte, error) {
	return []byte{PINGRESP << 4, 0}, nil
}

// DisconnectPacket represents a DISCONNECT packet (MQTT 3.1.1 and MQTT 5.0).
type DisconnectPacket struct {
	ReasonCode byte        // MQTT 5.0 ReasonCode (default 0x00 NormalDisconnection)
	Properties *Properties // MQTT 5.0 Properties
}

// Type returns the DISCONNECT control packet type identifier.
func (p *DisconnectPacket) Type() byte { return DISCONNECT }

// Encode serializes a DISCONNECT packet into wire format.
func (p *DisconnectPacket) Encode() ([]byte, error) {
	if p.ReasonCode == ReasonNormalDisconnection && (p.Properties == nil || p.Properties.IsEmpty()) {
		return []byte{DISCONNECT << 4, 0}, nil
	}

	propBytes, err := EncodePropertiesChecked(p.Properties)
	if err != nil {
		return nil, err
	}
	remLen := 1 + len(propBytes) // 1 byte ReasonCode + property bytes

	var vb [4]byte
	vbl, err := EncodeRemainingLengthChecked(remLen, vb[:])
	if err != nil {
		return nil, err
	}

	totalLen := 1 + vbl + remLen
	buf := make([]byte, totalLen)
	buf[0] = DISCONNECT << 4
	copy(buf[1:], vb[:vbl])

	offset := 1 + vbl
	buf[offset] = p.ReasonCode
	offset++
	copy(buf[offset:], propBytes)

	return buf, nil
}

// DecodeDisconnect parses a DISCONNECT packet payload (excluding fixed header).
func DecodeDisconnect(payload []byte, protoLevel ...byte) (*DisconnectPacket, error) {
	if len(protoLevel) > 0 && protoLevel[0] <= V311 {
		if len(payload) > 0 {
			return nil, ErrProtocolViolation
		}
		return &DisconnectPacket{ReasonCode: ReasonNormalDisconnection}, nil
	}
	if len(payload) == 0 {
		return &DisconnectPacket{ReasonCode: ReasonNormalDisconnection}, nil
	}

	reasonCode := payload[0]
	var props *Properties
	if len(payload) > 1 {
		p, consumed, err := DecodePropertiesFor(payload[1:], DISCONNECT)
		if err != nil {
			return nil, err
		}
		if 1+consumed != len(payload) {
			return nil, ErrProtocolViolation
		}
		props = p
	}

	return &DisconnectPacket{
		ReasonCode: reasonCode,
		Properties: props,
	}, nil
}
