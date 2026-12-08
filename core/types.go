package core

import (
	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/pipeline"
	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/server"
	"github.com/kannon007/AirMQ/pkg/store"
)

// Hook and security type aliases.

// Hook is the base interface implemented by all broker lifecycle and security hooks.
type Hook = hook.Hook

// BaseHook provides default no-op implementations for optional hook methods.
type BaseHook = hook.BaseHook

// NoopHook is a no-op hook implementation suitable for embedding or testing.
type NoopHook = hook.NoopHook

// ConnectHook intercepts client CONNECT authentication.
type ConnectHook = hook.ConnectHook

// AuthorizeHook enforces publish and subscribe topic authorization (ACL).
type AuthorizeHook = hook.AuthorizeHook

// PublishHook intercepts inbound PUBLISH packets prior to routing.
type PublishHook = hook.PublishHook

// DeliveredHook observes message deliveries to subscribers.
type DeliveredHook = hook.DeliveredHook

// DisconnectHook observes client disconnections.
type DisconnectHook = hook.DisconnectHook

// FullHook combines all hook interfaces into a single contract.
type FullHook = hook.FullHook

// ClientContext carries authenticated client metadata, transport info, and mTLS identity.
type ClientContext = hook.ClientContext

// AuthAction identifies whether an authorization check is for publish or subscribe.
type AuthAction = hook.AuthAction

// HookManager coordinates registered broker hooks.
type HookManager = hook.Manager

// StaticUser defines a static user credential entry for StaticAuthHook.
type StaticUser = hook.StaticUser

// StaticACLRule defines an ordered topic ACL rule for StaticAuthHook.
type StaticACLRule = hook.StaticACLRule

// StaticAuthConfig configures built-in static credential authentication and topic ACLs.
type StaticAuthConfig = hook.StaticAuthConfig

// StaticAuthHook implements ConnectHook and AuthorizeHook with atomic reloadable rules.
type StaticAuthHook = hook.StaticAuthHook

const (
	// AuthActionPublish represents an authorization check on an inbound PUBLISH.
	AuthActionPublish = hook.AuthActionPublish
	// AuthActionSubscribe represents an authorization check on SUBSCRIBE or retained replay.
	AuthActionSubscribe = hook.AuthActionSubscribe
)

// NewHookManager creates a new hook manager instance.
func NewHookManager() *hook.Manager {
	return hook.NewManager()
}

// NewStaticAuthHook creates a built-in static auth and ACL hook from cfg.
func NewStaticAuthHook(cfg StaticAuthConfig) *StaticAuthHook {
	return hook.NewStaticAuthHook(cfg)
}

// Protocol packet type aliases.

// ConnectPacket represents a decoded MQTT CONNECT packet.
type ConnectPacket = protocol.ConnectPacket

// PublishPacket represents a decoded MQTT PUBLISH packet.
type PublishPacket = protocol.PublishPacket

// Broker telemetry and model type aliases.

// OverviewStats holds real-time broker runtime and resource telemetry.
type OverviewStats = server.OverviewStats

// ClientSummary summarizes an active connected MQTT client.
type ClientSummary = server.ClientSummary

// ClientDetail provides detailed session, subscription, and mTLS identity info for a client.
type ClientDetail = server.ClientDetail

// SubscriptionSummary describes an active topic subscription.
type SubscriptionSummary = server.SubscriptionSummary

// RetainedSummary describes a stored retained message.
type RetainedSummary = server.RetainedSummary

// ListenerSummary describes an active network transport listener.
type ListenerSummary = server.ListenerSummary

// ClusterNodeSummary describes a single peer node in the cluster mesh.
type ClusterNodeSummary = server.ClusterNodeSummary

// ClusterSummary summarizes the cluster mesh membership and health state.
type ClusterSummary = server.ClusterSummary

// PipelineSummary summarizes the streaming data pipeline status and metrics.
type PipelineSummary = server.PipelineSummary

// Data integration rule and bridge type aliases.

// Rule defines a topic-matching forwarding rule bound to a data bridge.
type Rule = pipeline.Rule

// RuleAction defines the target sink action executed when a Rule matches.
type RuleAction = pipeline.RuleAction

// RuleStatus reports the runtime status and metrics of a forwarding rule.
type RuleStatus = pipeline.RuleStatus

// Bridge defines a shared external sink connection resource (Kafka, Redpanda, NATS).
type Bridge = pipeline.Bridge

// BridgeStatus reports the health, circuit-breaker, and throughput status of a Bridge.
type BridgeStatus = pipeline.BridgeStatus

// RulePingResult reports the connectivity probe result for a rule or bridge.
type RulePingResult = pipeline.RulePingResult

// Transport configuration and listener type aliases.

// TLSConfig configures the MQTT over TLS (and optional mTLS) listener.
type TLSConfig = server.TLSConfig

// WSConfig configures the MQTT over WebSocket / WSS listener.
type WSConfig = server.WSConfig

// QUICConfig configures the MQTT over QUIC (UDP) listener.
type QUICConfig = server.QUICConfig

// TransportListener is the interface implemented by pluggable network transport listeners.
type TransportListener = server.TransportListener

// Storage type aliases.

// MessageStore defines the persistence interface for retained messages, offline queues, and sessions.
type MessageStore = store.MessageStore

// FileStoreOptions configures FileStore durability and offline queue limits before WAL recovery runs.
type FileStoreOptions = store.FileStoreOptions

// MessageHandler is the callback function invoked for in-process subscriptions.
type MessageHandler func(topic string, payload []byte)
