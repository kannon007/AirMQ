package store

import (
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

// DefaultMaxOfflinePerClient is the default maximum number of queued offline messages per client.
const DefaultMaxOfflinePerClient = 10000

// PersistedSub represents a serialized MQTT subscription stored for persistent sessions.
type PersistedSub struct {
	QoS               byte `json:"qos"`
	NoLocal           bool `json:"no_local,omitempty"`
	RetainAsPublished bool `json:"retain_as_published,omitempty"`
	RetainHandling    byte `json:"retain_handling,omitempty"`
	SubscriptionID    int  `json:"subscription_id,omitempty"`
}

// PersistedInflight represents an unacknowledged outbound QoS 1 or QoS 2 message persisted with a session.
type PersistedInflight struct {
	PacketID uint16        `json:"packet_id"`
	State    uint8         `json:"state"`
	Message  StoredMessage `json:"message"`
}

// PersistedSession represents a durable client session persisted across broker restarts.
type PersistedSession struct {
	ClientID       string                    `json:"client_id"`
	CleanSession   bool                      `json:"clean_session"`
	ExpiryInterval uint32                    `json:"expiry_interval"`
	DisconnectedAt int64                     `json:"disconnected_at"`
	Subscriptions  map[string]PersistedSub   `json:"subscriptions,omitempty"`
	Inflight       []PersistedInflight       `json:"inflight,omitempty"`
	QoS2Inflight   []uint16                  `json:"qos2_inflight,omitempty"`
	QoS2Packets    []*protocol.PublishPacket `json:"qos2_packets,omitempty"`
}

// MessageStore defines the storage interface for retained messages, offline queues, and persistent sessions.
type MessageStore interface {
	// Retained messages
	SetRetained(topic string, msg *protocol.PublishPacket) error
	GetRetained(topic string) (*protocol.PublishPacket, error)
	DeleteRetained(topic string) error
	GetAllRetained() ([]*protocol.PublishPacket, error)

	// Offline messages for persistent sessions
	StoreOffline(clientID string, msg *protocol.PublishPacket) error
	FetchOffline(clientID string) ([]*protocol.PublishPacket, error)
	ClearOffline(clientID string) error

	// Persistent sessions
	SaveSession(sess *PersistedSession) error
	DeleteSession(clientID string) error
	LoadAllSessions() ([]*PersistedSession, error)

	Close() error
}

// OfflineBatchStore is an optional extension of MessageStore that supports bounded,
// incremental batch retrieval of offline messages without loading entire queues into memory.
type OfflineBatchStore interface {
	// FetchOfflineBatch pops up to limit non-expired offline messages for clientID,
	// deleting only those popped (and any encountered expired) keys, and reports whether
	// additional offline messages remain.
	// When limit <= 0, no messages are popped and hasMore reports whether any messages are queued.
	FetchOfflineBatch(clientID string, limit int) (msgs []*protocol.PublishPacket, hasMore bool, err error)
}

// RetainedEntry pairs a retained PublishPacket with the timestamp it was persisted.
type RetainedEntry struct {
	Packet  *protocol.PublishPacket
	SavedAt time.Time
}

// RetainedMetaStore is an optional extension of MessageStore that exposes retained
// messages alongside their storage timestamps.
type RetainedMetaStore interface {
	GetAllRetainedEntries() ([]RetainedEntry, error)
}

// StoredMessage is the persisted representation of a Publish packet.
type StoredMessage struct {
	Topic       string               `json:"topic"`
	Payload     []byte               `json:"payload"`
	QoS         byte                 `json:"qos"`
	Retain      bool                 `json:"retain"`
	PacketID    uint16               `json:"packet_id"`
	Properties  *protocol.Properties `json:"properties,omitempty"`
	SavedAt     int64                `json:"saved_at,omitempty"`
	SavedAtNano int64                `json:"saved_at_nano,omitempty"`
}

func (sm *StoredMessage) savedAtTime() time.Time {
	if sm == nil {
		return time.Time{}
	}
	if sm.SavedAtNano > 0 {
		return time.Unix(0, sm.SavedAtNano)
	}
	if sm.SavedAt > 0 {
		return time.Unix(sm.SavedAt, 0)
	}
	return time.Time{}
}

func cloneBytePtr(p *byte) *byte {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneUint16Ptr(p *uint16) *uint16 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneUint32Ptr(p *uint32) *uint32 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}

func cloneProperties(p *protocol.Properties) *protocol.Properties {
	if p == nil {
		return nil
	}
	cp := &protocol.Properties{
		PayloadFormatIndicator:          cloneBytePtr(p.PayloadFormatIndicator),
		MessageExpiryInterval:           cloneUint32Ptr(p.MessageExpiryInterval),
		ContentType:                     p.ContentType,
		ResponseTopic:                   p.ResponseTopic,
		CorrelationData:                 cloneBytes(p.CorrelationData),
		SubscriptionIdentifier:          cloneIntPtr(p.SubscriptionIdentifier),
		SessionExpiryInterval:           cloneUint32Ptr(p.SessionExpiryInterval),
		AssignedClientIdentifier:        p.AssignedClientIdentifier,
		ServerKeepAlive:                 cloneUint16Ptr(p.ServerKeepAlive),
		AuthenticationMethod:            p.AuthenticationMethod,
		AuthenticationData:              cloneBytes(p.AuthenticationData),
		RequestProblemInformation:       cloneBytePtr(p.RequestProblemInformation),
		WillDelayInterval:               cloneUint32Ptr(p.WillDelayInterval),
		RequestResponseInformation:      cloneBytePtr(p.RequestResponseInformation),
		ResponseInformation:             p.ResponseInformation,
		ServerReference:                 p.ServerReference,
		ReasonString:                    p.ReasonString,
		ReceiveMaximum:                  cloneUint16Ptr(p.ReceiveMaximum),
		TopicAliasMaximum:               cloneUint16Ptr(p.TopicAliasMaximum),
		TopicAlias:                      cloneUint16Ptr(p.TopicAlias),
		MaximumQoS:                      cloneBytePtr(p.MaximumQoS),
		RetainAvailable:                 cloneBytePtr(p.RetainAvailable),
		MaximumPacketSize:               cloneUint32Ptr(p.MaximumPacketSize),
		WildcardSubscriptionAvailable:   cloneBytePtr(p.WildcardSubscriptionAvailable),
		SubscriptionIdentifierAvailable: cloneBytePtr(p.SubscriptionIdentifierAvailable),
		SharedSubscriptionAvailable:     cloneBytePtr(p.SharedSubscriptionAvailable),
	}
	if p.SubscriptionIdentifiers != nil {
		cp.SubscriptionIdentifiers = append([]int(nil), p.SubscriptionIdentifiers...)
	}
	if p.UserProperties != nil {
		cp.UserProperties = make([]protocol.UserPropertyEntry, len(p.UserProperties))
		copy(cp.UserProperties, p.UserProperties)
	}
	return cp
}

// ClonePublishForStorage returns a deep copy of msg safe for immutable storage.
func ClonePublishForStorage(msg *protocol.PublishPacket) *protocol.PublishPacket {
	if msg == nil {
		return nil
	}
	return &protocol.PublishPacket{
		ProtocolLevel: msg.ProtocolLevel,
		Dup:           msg.Dup,
		QoS:           msg.QoS,
		Retain:        msg.Retain,
		Topic:         msg.Topic,
		PacketID:      msg.PacketID,
		Properties:    cloneProperties(msg.Properties),
		Payload:       cloneBytes(msg.Payload),
	}
}

// FilterAndDecrementExpiry converts a StoredMessage into a cloned PublishPacket,
// returning (nil, false) if its MessageExpiryInterval has elapsed as of nowUnix.
func FilterAndDecrementExpiry(sm *StoredMessage, nowUnix int64) (*protocol.PublishPacket, bool) {
	if sm == nil {
		return nil, false
	}
	props := cloneProperties(sm.Properties)
	if props != nil && props.MessageExpiryInterval != nil && sm.SavedAt > 0 {
		elapsed := nowUnix - sm.SavedAt
		if elapsed < 0 {
			elapsed = 0
		}
		if uint64(elapsed) >= uint64(*props.MessageExpiryInterval) {
			return nil, false
		}
		rem := *props.MessageExpiryInterval - uint32(elapsed)
		props.MessageExpiryInterval = &rem
	}
	return &protocol.PublishPacket{
		Topic:      sm.Topic,
		Payload:    cloneBytes(sm.Payload),
		QoS:        sm.QoS,
		Retain:     sm.Retain,
		PacketID:   sm.PacketID,
		Properties: props,
	}, true
}

func clonePersistedSession(sess *PersistedSession) *PersistedSession {
	if sess == nil {
		return nil
	}
	cp := &PersistedSession{
		ClientID:       sess.ClientID,
		CleanSession:   sess.CleanSession,
		ExpiryInterval: sess.ExpiryInterval,
		DisconnectedAt: sess.DisconnectedAt,
	}
	if sess.Subscriptions != nil {
		cp.Subscriptions = make(map[string]PersistedSub, len(sess.Subscriptions))
		for k, v := range sess.Subscriptions {
			cp.Subscriptions[k] = v
		}
	}
	if sess.Inflight != nil {
		cp.Inflight = make([]PersistedInflight, len(sess.Inflight))
		for i, inf := range sess.Inflight {
			cp.Inflight[i] = PersistedInflight{
				PacketID: inf.PacketID,
				State:    inf.State,
				Message: StoredMessage{
					Topic:       inf.Message.Topic,
					Payload:     cloneBytes(inf.Message.Payload),
					QoS:         inf.Message.QoS,
					Retain:      inf.Message.Retain,
					PacketID:    inf.Message.PacketID,
					Properties:  cloneProperties(inf.Message.Properties),
					SavedAt:     inf.Message.SavedAt,
					SavedAtNano: inf.Message.SavedAtNano,
				},
			}
		}
	}
	if sess.QoS2Inflight != nil {
		cp.QoS2Inflight = append([]uint16(nil), sess.QoS2Inflight...)
	}
	if sess.QoS2Packets != nil {
		cp.QoS2Packets = make([]*protocol.PublishPacket, len(sess.QoS2Packets))
		for i, pkt := range sess.QoS2Packets {
			cp.QoS2Packets[i] = ClonePublishForStorage(pkt)
		}
	}
	return cp
}
