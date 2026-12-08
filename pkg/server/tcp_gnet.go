package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"log"
	"net"

	"github.com/panjf2000/gnet/v2"

	"github.com/kannon007/AirMQ/pkg/pipeline"
	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/trie"
)

type tcpTransportListener struct {
	addr string
}

func (l *tcpTransportListener) Name() string                  { return "tcp" }
func (l *tcpTransportListener) Protocol() string              { return "tcp" }
func (l *tcpTransportListener) Addr() net.Addr                { return staticAddr{network: "tcp", address: l.addr} }
func (l *tcpTransportListener) Start(_ PacketDispatcher) error { return nil }
func (l *tcpTransportListener) Stop(_ context.Context) error  { return nil }

// gnetEventHandler isolates gnet/v2 event callbacks from Server's public API.
type gnetEventHandler struct {
	gnet.BuiltinEventEngine
	s   *Server
	eng gnet.Engine
}

// OnBoot captures the gnet engine instance and signals server readiness.
func (h *gnetEventHandler) OnBoot(eng gnet.Engine) (action gnet.Action) {
	h.eng = eng
	h.s.setTCPStop(func(ctx context.Context) error {
		if err := eng.Validate(); err == nil {
			return eng.Stop(ctx)
		}
		return nil
	})
	if h.s.listeners != nil && h.s.tcpAddr != "" {
		hasTCP := false
		for _, l := range h.s.listeners.Listeners() {
			if l.Name() == "tcp" {
				hasTCP = true
				break
			}
		}
		if !hasTCP {
			h.s.listeners.Register(&tcpTransportListener{addr: h.s.tcpAddr})
		}
	}
	h.s.ensureBackgroundLoops()
	h.s.markReady()
	return gnet.None
}

// Start boots up the TCP gnet engine (or runs in headless no-TCP mode when cfg.Addr == "").
func (s *Server) Start() error {
	s.ensureBackgroundLoops()
	if s.cfg.Addr == "" {
		s.markReady()
		<-s.stopHeartbeat
		return nil
	}
	return gnet.Run(&gnetEventHandler{s: s}, s.cfg.Addr,
		gnet.WithMulticore(s.cfg.Multicore),
		gnet.WithReusePort(s.cfg.ReusePort),
		gnet.WithTCPKeepAlive(s.cfg.TCPKeepAlive),
		gnet.WithTCPNoDelay(gnet.TCPNoDelay),
		gnet.WithReadBufferCap(16*1024),
		gnet.WithWriteBufferCap(16*1024),
	)
}

// OnOpen is called when a new TCP socket connects.
func (h *gnetEventHandler) OnOpen(c gnet.Conn) (out []byte, action gnet.Action) {
	s := h.s
	var remoteAddr string
	if c.RemoteAddr() != nil {
		remoteAddr = c.RemoteAddr().String()
	}
	if !s.tryAcquireConn("tcp", remoteAddr) {
		return nil, gnet.Close
	}
	ctx := NewConnContext()
	ctx.Transport = "tcp"
	ctx.connCounted.Store(true)
	ctx.conn = newGnetClientConn(c, s.maxPendingWriteBytes(), func() {
		s.metrics.IncRateLimitDropped("publish")
	})
	c.SetContext(ctx)
	s.unauthedConns.Store(ctx.conn, ctx)
	return nil, gnet.None
}

// OnClose is called when a TCP socket is disconnected.
func (h *gnetEventHandler) OnClose(c gnet.Conn, err error) (action gnet.Action) {
	ctx, ok := c.Context().(*ConnContext)
	if ok && ctx != nil {
		if ctx.conn != nil {
			h.s.unauthedConns.Delete(ctx.conn)
		}
		var remoteAddr string
		if c.RemoteAddr() != nil {
			remoteAddr = c.RemoteAddr().String()
		}
		h.s.closeClient(ctx, remoteAddr, err)
	}
	return gnet.None
}

func toGnetAction(act TransportAction) gnet.Action {
	if act == ActionClose {
		return gnet.Close
	}
	return gnet.None
}

// OnTraffic handles stream parsing and packet routing with Two-Phase Frame Peek.
func (h *gnetEventHandler) OnTraffic(c gnet.Conn) (action gnet.Action) {
	s := h.s
	ctx, ok := c.Context().(*ConnContext)
	if !ok || ctx == nil || ctx.closing.Load() {
		return gnet.Close
	}
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[Server] Recovered from panic in OnTraffic for client %s (%s): %v", ctx.ClientID, c.RemoteAddr(), r)
			action = gnet.Close
		}
	}()
	ctx.Touch()

	buffered := c.InboundBuffered()
	if buffered < 2 {
		return gnet.None
	}

	// Phase 1: Two-Phase Frame Peek — inspect at most 5 header bytes before allocating c.cache
	// for a full Peek(buffered). If the first frame is incomplete, return gnet.None with 0 alloc.
	peekLen := buffered
	if peekLen > 5 {
		peekLen = 5
	}
	hdr, err := c.Peek(peekLen)
	if err != nil || len(hdr) < 2 {
		return gnet.None
	}
	firstRemLen, firstVarLen, remErr := protocol.DecodeRemainingLength(hdr[1:])
	if remErr != nil {
		if errors.Is(remErr, protocol.ErrIncompletePacket) {
			// Incomplete variable-byte integer (< 5 bytes); wait for more data.
			return gnet.None
		}
		connWrapper := ctx.conn
		if connWrapper == nil {
			connWrapper = newGnetClientConn(c, s.maxPendingWriteBytes(), func() {
				s.metrics.IncRateLimitDropped("publish")
			})
			ctx.conn = connWrapper
		}
		if ctx.IsAuthed() && ctx.GetProtocolLevel() == protocol.V50 {
			reason := protocol.ReasonMalformedPacket
			if errors.Is(remErr, protocol.ErrProtocolViolation) {
				reason = protocol.ReasonProtocolError
			}
			return toGnetAction(s.sendV5DisconnectAndClose(connWrapper, ctx, reason))
		}
		return gnet.Close
	}
	firstTotalLen := 1 + firstVarLen + firstRemLen
	firstMaxIn := s.maxInboundSize(ctx)
	if firstTotalLen > firstMaxIn {
		log.Printf("Client %s packet size %d exceeded max %d", ctx.ClientID, firstTotalLen, firstMaxIn)
		if ctx.IsAuthed() && ctx.GetProtocolLevel() == protocol.V50 {
			connWrapper := ctx.conn
			if connWrapper == nil {
				connWrapper = newGnetClientConn(c, s.maxPendingWriteBytes(), func() {
					s.metrics.IncRateLimitDropped("publish")
				})
				ctx.conn = connWrapper
			}
			return toGnetAction(s.sendV5DisconnectAndClose(connWrapper, ctx, protocol.ReasonPacketTooLarge))
		}
		return gnet.Close
	}
	if buffered < firstTotalLen {
		// Incomplete frame: do NOT call c.Peek(buffered); avoid c.cache allocation & memcpy.
		return gnet.None
	}

	// Phase 2: At least one complete frame is available; peek full buffer and ALWAYS discard consumed bytes.
	buf, err := c.Peek(buffered)
	if err != nil {
		return gnet.None
	}

	offset := 0
	for offset < len(buf) {
		maxIn := s.maxInboundSize(ctx)
		protoLevel := ctx.GetProtocolLevel()

		// Fast-Path: Safe direct wire forwarding for authenticated V3.1.1 QoS 0 PUBLISH
		if ctx.IsAuthed() && (buf[offset]>>4) == protocol.PUBLISH {
			flags := buf[offset] & 0x0F
			dup := (flags & 0x08) != 0
			qos := (flags >> 1) & 0x03
			retain := (flags & 0x01) != 0

			if !dup && qos == protocol.QoS0 && !retain &&
				!s.hookMgr.HasPublishHooks() && !s.hookMgr.HasAuthorizeHooks() && !s.hookMgr.HasDeliveredHooks() &&
				s.clusterRouter == nil && !s.hasSharedSubs.Load() && protoLevel != protocol.V50 {
				remLen, varByteLen, err := protocol.DecodeRemainingLength(buf[offset+1:])
				if err == nil && varByteLen > 0 {
					totalLen := 1 + varByteLen + remLen
					if totalLen > maxIn {
						log.Printf("Client %s packet size %d exceeded max %d", ctx.ClientID, totalLen, maxIn)
						if offset > 0 {
							_, _ = c.Discard(offset)
						}
						return gnet.Close
					}
					if offset+totalLen <= len(buf) {
						if remLen >= 2 {
							topicStart := offset + 1 + varByteLen
							topicLen := int(binary.BigEndian.Uint16(buf[topicStart:]))
							if 2+topicLen <= remLen {
								topicBytes := buf[topicStart+2 : topicStart+2+topicLen]
								topicStr := pipeline.BytesToString(topicBytes)
								if !protocol.ValidatePublishTopic(topicStr) || s.exceedsMaxTopicLevels(topicStr) {
									if offset > 0 {
										_, _ = c.Discard(offset)
									}
									return gnet.Close
								}
								if s.pubLimiter != nil && !s.pubLimiter.Allow(ctx.ClientID) {
									s.metrics.IncRateLimitDropped("publish")
									offset += totalLen
									continue
								}
								payloadStart := topicStart + 2 + topicLen
								payloadBytes := buf[payloadStart : offset+totalLen]

								hasPipeRouter := s.pipelineRouter != nil && s.pipelineRouter.HasPipelines()
								hasPipe := s.pipeline != nil
								hasInternal := s.hasInternalSubs.Load()

								if !hasPipeRouter && !hasPipe && !hasInternal {
									s.metrics.IncMsgReceived(0)
									s.metrics.AddBytesReceived(totalLen)
									var subScratch [32]trie.Subscriber
									subs := s.router.MatchForSenderInto(topicStr, ctx.ClientID, subScratch[:0], s.isClientOnline)
									if len(subs) > 0 {
										s.fastDispatchQoS0Matched(ctx, topicStr, payloadBytes, nil, buf[offset:offset+totalLen], subs)
									}
									offset += totalLen
									continue
								}

								ownedTopic := string(topicBytes)
								ownedPayload := append([]byte(nil), payloadBytes...)
								mutated := false

								if hasPipeRouter {
									pipeMsg := pipeline.AcquireMessage()
									pipeMsg.ClientID = ctx.ClientID
									pipeMsg.Username = ctx.Username
									pipeMsg.Topic = ownedTopic
									pipeMsg.Payload = ownedPayload
									pipeMsg.QoS = 0

									err := s.pipelineRouter.Process(context.Background(), pipeMsg)
									if err == nil {
										if pipeMsg.Topic != ownedTopic || !bytes.Equal(pipeMsg.Payload, payloadBytes) {
											ownedTopic = pipeMsg.Topic
											ownedPayload = append([]byte(nil), pipeMsg.Payload...)
											mutated = true
										}
									}
									pipeline.ReleaseMessage(pipeMsg)

									if err != nil {
										offset += totalLen
										continue
									}
								}

								s.metrics.IncMsgReceived(0)
								s.metrics.AddBytesReceived(totalLen)
								if hasPipe {
									s.pipeline.IngestDirect(ctx.ClientID, ownedTopic, ownedPayload, 0)
								}
								var v3WireOwned []byte
								if !mutated {
									v3WireOwned = make([]byte, totalLen)
									copy(v3WireOwned, buf[offset:offset+totalLen])
								}
								s.fastDispatchQoS0(ctx, ownedTopic, ownedPayload, v3WireOwned)
								offset += totalLen
								continue
							}
						}
					} else {
						// Incomplete packet in stream, wait for more data
						break
					}
				}
			}
		}

		pkt, consumed, err := protocol.DecodePacketLimit(buf[offset:], maxIn, protoLevel)
		if err != nil {
			log.Printf("Packet decode error: %v, closing connection", err)
			if offset > 0 {
				_, _ = c.Discard(offset)
			}
			connWrapper := ctx.conn
			if connWrapper == nil {
				connWrapper = newGnetClientConn(c, s.maxPendingWriteBytes(), func() {
					s.metrics.IncRateLimitDropped("publish")
				})
				ctx.conn = connWrapper
			}
			return toGnetAction(s.handleDecodeError(connWrapper, ctx, err, buf[offset:]))
		}
		if consumed == 0 || pkt == nil {
			break
		}
		offset += consumed

		connWrapper := ctx.conn
		if connWrapper == nil {
			connWrapper = newGnetClientConn(c, s.maxPendingWriteBytes(), func() {
				s.metrics.IncRateLimitDropped("publish")
			})
			ctx.conn = connWrapper
		}
		act := s.handlePacket(connWrapper, ctx, pkt)
		if act != ActionNone {
			_, _ = c.Discard(offset)
			return toGnetAction(act)
		}
	}

	if offset > 0 {
		_, _ = c.Discard(offset)
	}
	return gnet.None
}
