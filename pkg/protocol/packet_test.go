package protocol

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestEncodeDecodeRemainingLength(t *testing.T) {
	testCases := []int{0, 64, 127, 128, 16383, 16384, 2097151, 2097152, 268435455}
	var buf [4]byte

	for _, length := range testCases {
		encodedLen := EncodeRemainingLength(length, buf[:])
		decodedLen, consumed, err := DecodeRemainingLength(buf[:encodedLen])
		if err != nil {
			t.Fatalf("Failed to decode length %d: %v", length, err)
		}
		if consumed != encodedLen {
			t.Fatalf("Consumed mismatch for %d: got %d, want %d", length, consumed, encodedLen)
		}
		if decodedLen != length {
			t.Fatalf("Decoded length mismatch: got %d, want %d", decodedLen, length)
		}
	}
}

func TestPublishEncodeDecode(t *testing.T) {
	pub := &PublishPacket{
		Dup:      false,
		QoS:      QoS1,
		Retain:   true,
		Topic:    "sensor/temperature/room1",
		PacketID: 1024,
		Payload:  []byte("25.6"),
	}

	encoded, err := pub.Encode()
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	pkt, consumed, err := DecodePacket(encoded)
	if err != nil {
		t.Fatalf("DecodePacket failed: %v", err)
	}
	if consumed != len(encoded) {
		t.Fatalf("Consumed %d, expected %d", consumed, len(encoded))
	}

	decodedPub, ok := pkt.(*PublishPacket)
	if !ok {
		t.Fatalf("Expected *PublishPacket, got %T", pkt)
	}

	if decodedPub.Topic != pub.Topic {
		t.Errorf("Topic: got %q, want %q", decodedPub.Topic, pub.Topic)
	}
	if decodedPub.QoS != pub.QoS {
		t.Errorf("QoS: got %d, want %d", decodedPub.QoS, pub.QoS)
	}
	if decodedPub.Retain != pub.Retain {
		t.Errorf("Retain: got %v, want %v", decodedPub.Retain, pub.Retain)
	}
	if decodedPub.PacketID != pub.PacketID {
		t.Errorf("PacketID: got %d, want %d", decodedPub.PacketID, pub.PacketID)
	}
	if !bytes.Equal(decodedPub.Payload, pub.Payload) {
		t.Errorf("Payload: got %q, want %q", string(decodedPub.Payload), string(pub.Payload))
	}
}

func TestPingreqPingresp(t *testing.T) {
	req := &PingreqPacket{}
	data, err := req.Encode()
	if err != nil {
		t.Fatalf("Pingreq encode failed: %v", err)
	}

	pkt, consumed, err := DecodePacket(data)
	if err != nil {
		t.Fatalf("Pingreq decode failed: %v", err)
	}
	if consumed != 2 || pkt.Type() != PINGREQ {
		t.Fatalf("Expected PINGREQ, got type %d", pkt.Type())
	}

	resp := &PingrespPacket{}
	data, err = resp.Encode()
	if err != nil {
		t.Fatalf("Pingresp encode failed: %v", err)
	}
	pkt, consumed, err = DecodePacket(data)
	if err != nil {
		t.Fatalf("Pingresp decode failed: %v", err)
	}
	if consumed != 2 || pkt.Type() != PINGRESP {
		t.Fatalf("Expected PINGRESP, got type %d", pkt.Type())
	}
}

func TestDecodePacketLimitAndFixedHeaderFlags(t *testing.T) {
	// Incomplete packet whose declared length exceeds maxPacketSize must fail immediately
	oversizeHeader := []byte{PUBLISH << 4, 0x80, 0x02, 0x00, 0x01} // remLen = 256, totalLen = 259, len(buf) = 5
	_, _, err := DecodePacketLimit(oversizeHeader, 128, V311)
	if err != ErrPacketTooLarge {
		t.Fatalf("Expected ErrPacketTooLarge, got %v", err)
	}

	// Fixed header reserved flags checks
	badZeroFlagTypes := []byte{CONNECT, CONNACK, PUBACK, PUBREC, PUBCOMP, SUBACK, UNSUBACK, PINGREQ, PINGRESP, DISCONNECT}
	for _, pt := range badZeroFlagTypes {
		_, _, err := DecodePacket([]byte{(pt << 4) | 0x01, 0x00}, V311)
		if err != ErrProtocolViolation {
			t.Errorf("packet type %d with non-zero flags: expected ErrProtocolViolation, got %v", pt, err)
		}
	}

	badTwoFlagTypes := []byte{PUBREL, SUBSCRIBE, UNSUBSCRIBE}
	for _, pt := range badTwoFlagTypes {
		_, _, err := DecodePacket([]byte{(pt << 4) | 0x00, 0x00}, V311)
		if err != ErrProtocolViolation {
			t.Errorf("packet type %d with flags != 0x02: expected ErrProtocolViolation, got %v", pt, err)
		}
	}

	// PUBLISH QoS 0 with DUP=1
	if _, _, err := DecodePacket([]byte{(PUBLISH << 4) | 0x08, 0x04, 0x00, 0x01, 'a', 'b'}, V311); err != ErrProtocolViolation {
		t.Fatalf("PUBLISH QoS0 DUP=1: expected ErrProtocolViolation, got %v", err)
	}
	// PUBLISH QoS 3
	if _, _, err := DecodePacket([]byte{(PUBLISH << 4) | 0x06, 0x04, 0x00, 0x01, 'a', 'b'}, V311); err != ErrProtocolViolation {
		t.Fatalf("PUBLISH QoS3: expected ErrProtocolViolation, got %v", err)
	}

	// PINGREQ / PINGRESP with non-zero remLen
	if _, _, err := DecodePacket([]byte{PINGREQ << 4, 0x01, 0x00}, V311); err != ErrProtocolViolation {
		t.Fatalf("PINGREQ remLen!=0: expected ErrProtocolViolation, got %v", err)
	}
	if _, _, err := DecodePacket([]byte{PINGRESP << 4, 0x01, 0x00}, V311); err != ErrProtocolViolation {
		t.Fatalf("PINGRESP remLen!=0: expected ErrProtocolViolation, got %v", err)
	}

	// AUTH rejected on V3.1.1
	if _, _, err := DecodePacket([]byte{AUTH << 4, 0x00}, V311); err != ErrProtocolViolation {
		t.Fatalf("AUTH on V3.1.1: expected ErrProtocolViolation, got %v", err)
	}
}

func TestConnectValidationAndDeepCopy(t *testing.T) {
	// Valid CONNECT with Will and Password to verify deep-copy
	pkt := &ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: V311,
		CleanSession:  true,
		WillFlag:      true,
		WillQoS:       1,
		WillTopic:     "status/c1",
		WillMessage:   []byte("offline"),
		UsernameFlag:  true,
		Username:      "alice",
		PasswordFlag:  true,
		Password:      []byte("secret"),
		ClientID:      "c1",
	}
	wire, err := pkt.Encode()
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	buf := append([]byte(nil), wire...)
	decoded, _, err := DecodePacket(buf, V311)
	if err != nil {
		t.Fatalf("DecodePacket failed: %v", err)
	}
	// Mutate backing buffer
	for i := range buf {
		buf[i] = 'X'
	}
	dc := decoded.(*ConnectPacket)
	if string(dc.WillMessage) != "offline" {
		t.Fatalf("WillMessage aliased decode buffer: got %q", string(dc.WillMessage))
	}
	if string(dc.Password) != "secret" {
		t.Fatalf("Password aliased decode buffer: got %q", string(dc.Password))
	}

	// Reserved connect flag bit 0 must be 0
	badReserved := []byte{
		0x00, 0x04, 'M', 'Q', 'T', 'T', V311,
		0x03, // reserved bit 0 set
		0x00, 0x3C, 0x00, 0x02, 'c', '1',
	}
	if _, err := DecodeConnect(badReserved); err != ErrProtocolViolation {
		t.Fatalf("Connect reserved flag bit 0: expected ErrProtocolViolation, got %v", err)
	}

	// !willFlag with willQoS != 0 or willRetain
	badWillFlags := []byte{
		0x00, 0x04, 'M', 'Q', 'T', 'T', V311,
		0x0A, // willFlag=0, willQoS=1
		0x00, 0x3C, 0x00, 0x02, 'c', '1',
	}
	if _, err := DecodeConnect(badWillFlags); err != ErrProtocolViolation {
		t.Fatalf("Connect !willFlag with willQoS!=0: expected ErrProtocolViolation, got %v", err)
	}

	// V3.1.1 password without username
	badPwdNoUser := []byte{
		0x00, 0x04, 'M', 'Q', 'T', 'T', V311,
		0x42, // passwordFlag=1, usernameFlag=0
		0x00, 0x3C, 0x00, 0x02, 'c', '1', 0x00, 0x01, 'p',
	}
	if _, err := DecodeConnect(badPwdNoUser); err != ErrProtocolViolation {
		t.Fatalf("Connect V3.1.1 password without username: expected ErrProtocolViolation, got %v", err)
	}

	// Invalid UTF-8 in ClientID
	badUTF8 := []byte{
		0x00, 0x04, 'M', 'Q', 'T', 'T', V311,
		0x02,
		0x00, 0x3C, 0x00, 0x02, 0xff, 0xfe,
	}
	if _, err := DecodeConnect(badUTF8); err != ErrProtocolViolation {
		t.Fatalf("Connect invalid UTF-8 ClientID: expected ErrProtocolViolation, got %v", err)
	}
}

func TestConnackEncodeV3AndV5(t *testing.T) {
	// V3.1.1 client must NEVER receive V5 properties or codes > 5, and SessionPresent must be 0 when code != 0
	caV3 := &ConnackPacket{
		ProtocolLevel:  V311,
		SessionPresent: true,
		ReasonCode:     ReasonNotAuthorized,
		Properties:     &Properties{ReasonString: "denied"},
	}
	rawV3, err := caV3.Encode()
	if err != nil {
		t.Fatalf("V3 CONNACK encode failed: %v", err)
	}
	if !bytes.Equal(rawV3, []byte{CONNACK << 4, 2, 0, CodeNotAuthorized}) {
		t.Fatalf("V3 CONNACK mismatch: got %x", rawV3)
	}

	// V5.0 client with V3 ReturnCode maps cleanly to V5 reason code and forces SessionPresent=false
	caV5 := &ConnackPacket{
		ProtocolLevel:  V50,
		SessionPresent: true,
		ReturnCode:     CodeBadUsernameOrPassword,
	}
	rawV5, err := caV5.Encode()
	if err != nil {
		t.Fatalf("V5 CONNACK encode failed: %v", err)
	}
	pkt, _, err := DecodePacket(rawV5, V50)
	if err != nil {
		t.Fatalf("V5 CONNACK decode failed: %v", err)
	}
	dec := pkt.(*ConnackPacket)
	if dec.SessionPresent {
		t.Fatalf("V5 CONNACK SessionPresent should be false when error code != 0")
	}
	if dec.ReasonCode != ReasonBadUserOrPassword {
		t.Fatalf("V5 CONNACK ReasonCode mismatch: got 0x%02x, want 0x%02x", dec.ReasonCode, ReasonBadUserOrPassword)
	}
}

func TestSubscribeAndPublishValidation(t *testing.T) {
	// PUBLISH QoS 1 with PacketID 0 -> ErrProtocolViolation
	if _, err := DecodePublish(0x02, []byte{0x00, 0x01, 'a', 0x00, 0x00}, V311); err != ErrProtocolViolation {
		t.Fatalf("PUBLISH QoS1 PacketID=0: expected ErrProtocolViolation, got %v", err)
	}

	// PUBLISH empty topic on V3 -> ErrProtocolViolation
	if _, err := DecodePublish(0x00, []byte{0x00, 0x00, 'h', 'i'}, V311); err != ErrProtocolViolation {
		t.Fatalf("PUBLISH empty topic V3: expected ErrProtocolViolation, got %v", err)
	}

	// SUBSCRIBE PacketID 0 -> ErrProtocolViolation
	if _, err := DecodeSubscribe([]byte{0x00, 0x00, 0x00, 0x01, 'a', 0x00}, V311); err != ErrProtocolViolation {
		t.Fatalf("SUBSCRIBE PacketID=0: expected ErrProtocolViolation, got %v", err)
	}

	// SUBSCRIBE reserved option bits -> ErrProtocolViolation
	if _, err := DecodeSubscribe([]byte{0x00, 0x01, 0x00, 0x00, 0x01, 'a', 0x40}, V50); err != ErrProtocolViolation {
		t.Fatalf("SUBSCRIBE reserved opts: expected ErrProtocolViolation, got %v", err)
	}

	// SUBSCRIBE QoS 3 -> ErrProtocolViolation
	if _, err := DecodeSubscribe([]byte{0x00, 0x01, 0x00, 0x01, 'a', 0x03}, V311); err != ErrProtocolViolation {
		t.Fatalf("SUBSCRIBE QoS 3: expected ErrProtocolViolation, got %v", err)
	}

	// SUBSCRIBE RetainHandling 3 -> ErrProtocolViolation
	if _, err := DecodeSubscribe([]byte{0x00, 0x01, 0x00, 0x00, 0x01, 'a', 0x30}, V50); err != ErrProtocolViolation {
		t.Fatalf("SUBSCRIBE RH 3: expected ErrProtocolViolation, got %v", err)
	}

	// SUBSCRIBE shared + NoLocal -> ErrProtocolViolation
	sharedNoLocal := []byte{
		0x00, 0x01, // PacketID 1
		0x00,       // V5 props len 0
		0x00, 0x0A, '$', 's', 'h', 'a', 'r', 'e', '/', 'g', '/', 't',
		0x04, // NoLocal=1
	}
	if _, err := DecodeSubscribe(sharedNoLocal, V50); err != ErrProtocolViolation {
		t.Fatalf("SUBSCRIBE $share with NoLocal: expected ErrProtocolViolation, got %v", err)
	}

	// UNSUBSCRIBE PacketID 0 -> ErrProtocolViolation
	if _, err := DecodeUnsubscribe([]byte{0x00, 0x00, 0x00, 0x01, 'a'}, V311); err != ErrProtocolViolation {
		t.Fatalf("UNSUBSCRIBE PacketID=0: expected ErrProtocolViolation, got %v", err)
	}
}

func TestHardening_MQIsdpBoundsPacketIDZeroOversizeAndTrailing(t *testing.T) {
	// 1. 10-byte and 11-byte MQIsdp v3 CONNECT must return ErrIncompletePacket without panicking
	mqisdp10 := []byte{0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x03, 0x02}
	if _, err := DecodeConnect(mqisdp10); err != ErrIncompletePacket {
		t.Fatalf("10-byte MQIsdp: expected ErrIncompletePacket, got %v", err)
	}
	mqisdp11 := []byte{0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x03, 0x02, 0x00}
	if _, err := DecodeConnect(mqisdp11); err != ErrIncompletePacket {
		t.Fatalf("11-byte MQIsdp: expected ErrIncompletePacket, got %v", err)
	}
	// Truncated before connectFlags with custom 8-byte protocol name check
	shortBuf := []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0x02, 0x00}
	if _, err := DecodeConnect(shortBuf); err != ErrIncompletePacket {
		t.Fatalf("9-byte CONNECT: expected ErrIncompletePacket, got %v", err)
	}

	// 2. ACK packets with PacketID == 0 must be rejected
	zeroPID := []byte{0x00, 0x00}
	if _, err := DecodePuback(zeroPID); err != ErrProtocolViolation {
		t.Fatalf("DecodePuback pid=0: expected ErrProtocolViolation, got %v", err)
	}
	if _, err := DecodePubrec(zeroPID); err != ErrProtocolViolation {
		t.Fatalf("DecodePubrec pid=0: expected ErrProtocolViolation, got %v", err)
	}
	if _, err := DecodePubrel(zeroPID); err != ErrProtocolViolation {
		t.Fatalf("DecodePubrel pid=0: expected ErrProtocolViolation, got %v", err)
	}
	if _, err := DecodePubcomp(zeroPID); err != ErrProtocolViolation {
		t.Fatalf("DecodePubcomp pid=0: expected ErrProtocolViolation, got %v", err)
	}

	// 3. Oversized remaining length & >65535 field lengths return errors without panic or truncation
	var vb [4]byte
	if n := EncodeRemainingLength(MaxRemainingLength+1, vb[:]); n != 0 {
		t.Fatalf("EncodeRemainingLength oversize should return 0, got %d", n)
	}
	if _, err := EncodeRemainingLengthChecked(MaxRemainingLength+1, vb[:]); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("EncodeRemainingLengthChecked oversize: expected ErrPacketTooLarge, got %v", err)
	}
	if _, err := EncodeRemainingLengthChecked(-1, vb[:]); err != ErrMalformedRemaining {
		t.Fatalf("EncodeRemainingLengthChecked negative: expected ErrMalformedRemaining, got %v", err)
	}

	tooLong := strings.Repeat("a", MaxFieldLength+1)
	if _, err := (&ConnectPacket{ClientID: tooLong}).Encode(); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("ConnectPacket oversized ClientID: expected ErrPacketTooLarge, got %v", err)
	}
	if _, err := (&PublishPacket{Topic: tooLong}).Encode(); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("PublishPacket oversized Topic: expected ErrPacketTooLarge, got %v", err)
	}
	if _, err := (&PublishPacket{Topic: "a/b", Payload: make([]byte, MaxRemainingLength+1)}).Encode(); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("PublishPacket oversized Payload: expected ErrPacketTooLarge, got %v", err)
	}
	if _, err := (&SubscribePacket{PacketID: 1, Topics: []TopicSub{{Topic: tooLong, QoS: 1}}}).Encode(); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("SubscribePacket oversized Topic: expected ErrPacketTooLarge, got %v", err)
	}
	if _, err := (&UnsubscribePacket{PacketID: 1, Topics: []string{tooLong}}).Encode(); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("UnsubscribePacket oversized Topic: expected ErrPacketTooLarge, got %v", err)
	}
	if _, err := EncodePropertiesChecked(&Properties{ContentType: tooLong}); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("EncodePropertiesChecked oversized ContentType: expected ErrPacketTooLarge, got %v", err)
	}
	if _, err := EncodePropertiesChecked(&Properties{CorrelationData: make([]byte, MaxFieldLength+1)}); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("EncodePropertiesChecked oversized CorrelationData: expected ErrPacketTooLarge, got %v", err)
	}

	// 4. Trailing garbage bytes rejected across CONNECT, CONNACK, ACK, DISCONNECT, AUTH
	validConn, _ := (&ConnectPacket{ProtocolName: "MQTT", ProtocolLevel: V311, CleanSession: true, ClientID: "c1"}).Encode()
	// Strip fixed header (2 bytes) and append garbage byte
	if _, err := DecodeConnect(append(append([]byte(nil), validConn[2:]...), 0xFF)); err != ErrProtocolViolation {
		t.Fatalf("DecodeConnect trailing byte: expected ErrProtocolViolation, got %v", err)
	}

	// CONNACK v3.1.1 with trailing garbage (3 bytes instead of 2)
	if _, err := DecodeConnack([]byte{0x00, 0x00, 0x00, 0x99}); err != ErrProtocolViolation {
		t.Fatalf("DecodeConnack trailing byte: expected ErrProtocolViolation, got %v", err)
	}
	// CONNACK v5 with valid 0-length properties + trailing garbage
	if _, err := DecodeConnack([]byte{0x00, 0x00, 0x00, 0xAA}); err != ErrProtocolViolation {
		t.Fatalf("DecodeConnack v5 trailing byte: expected ErrProtocolViolation, got %v", err)
	}

	// PUBACK/PUBREC/PUBREL/PUBCOMP with trailing garbage after 0-len properties
	ackTrailing := []byte{0x00, 0x01, 0x00, 0x00, 0xAB}
	if _, err := DecodePuback(ackTrailing); err != ErrProtocolViolation {
		t.Fatalf("DecodePuback trailing byte: expected ErrProtocolViolation, got %v", err)
	}
	if _, err := DecodePubrec(ackTrailing); err != ErrProtocolViolation {
		t.Fatalf("DecodePubrec trailing byte: expected ErrProtocolViolation, got %v", err)
	}
	if _, err := DecodePubrel(ackTrailing); err != ErrProtocolViolation {
		t.Fatalf("DecodePubrel trailing byte: expected ErrProtocolViolation, got %v", err)
	}
	if _, err := DecodePubcomp(ackTrailing); err != ErrProtocolViolation {
		t.Fatalf("DecodePubcomp trailing byte: expected ErrProtocolViolation, got %v", err)
	}

	// DISCONNECT with trailing garbage after properties
	if _, err := DecodeDisconnect([]byte{0x00, 0x00, 0xCC}); err != ErrProtocolViolation {
		t.Fatalf("DecodeDisconnect trailing byte: expected ErrProtocolViolation, got %v", err)
	}

	// AUTH with trailing garbage after properties
	if _, err := DecodeAuth([]byte{0x00, 0x00, 0xDD}); err != ErrProtocolViolation {
		t.Fatalf("DecodeAuth trailing byte: expected ErrProtocolViolation, got %v", err)
	}
}

func TestPatchPublishPacketID(t *testing.T) {
	exp60 := uint32(60)
	cases := []struct {
		name string
		pkt  *PublishPacket
		pid  uint16
	}{
		{
			name: "v311_qos1_small",
			pkt: &PublishPacket{
				ProtocolLevel: V311,
				QoS:           QoS1,
				Topic:         "sensors/room1/temp",
				PacketID:      1,
				Payload:       []byte("23.5"),
			},
			pid: 0x1234,
		},
		{
			name: "v311_qos2_large_varint",
			pkt: &PublishPacket{
				ProtocolLevel: V311,
				QoS:           QoS2,
				Retain:        true,
				Dup:           true,
				Topic:         "factory/line1/telemetry",
				PacketID:      1,
				Payload:       bytes.Repeat([]byte("A"), 20000),
			},
			pid: 0xBEEF,
		},
		{
			name: "v5_qos1_with_props",
			pkt: &PublishPacket{
				ProtocolLevel: V50,
				QoS:           QoS1,
				Topic:         "v5/topic/alpha",
				PacketID:      1,
				Payload:       []byte(`{"ok":true}`),
				Properties: &Properties{
					MessageExpiryInterval:   &exp60,
					ContentType:             "application/json",
					SubscriptionIdentifiers: []int{7, 42},
				},
			},
			pid: 65535,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wire, err := tc.pkt.Encode()
			if err != nil {
				t.Fatalf("Encode placeholder failed: %v", err)
			}
			if !PatchPublishPacketID(wire, tc.pid) {
				t.Fatalf("PatchPublishPacketID returned false")
			}

			expectedPkt := *tc.pkt
			expectedPkt.PacketID = tc.pid
			want, err := expectedPkt.Encode()
			if err != nil {
				t.Fatalf("Encode expected failed: %v", err)
			}
			if !bytes.Equal(wire, want) {
				t.Fatalf("patched wire bytes mismatch:\ngot:  %x\nwant: %x", wire, want)
			}
		})
	}

	// QoS 0 must return false and not mutate wire bytes
	qos0Wire, _ := (&PublishPacket{ProtocolLevel: V311, QoS: QoS0, Topic: "a/b", Payload: []byte("hi")}).Encode()
	orig := append([]byte(nil), qos0Wire...)
	if PatchPublishPacketID(qos0Wire, 99) {
		t.Fatalf("expected false for QoS 0 publish")
	}
	if !bytes.Equal(qos0Wire, orig) {
		t.Fatalf("QoS 0 wire bytes mutated")
	}

	// Non-PUBLISH packet must return false
	if PatchPublishPacketID([]byte{0xC0, 0x00}, 1) {
		t.Fatalf("expected false for PINGREQ")
	}
}
