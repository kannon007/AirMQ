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

// OnBoot captures the gnet engine instance.
func (s *Server) OnBoot(eng gnet.Engine) (action gnet.Action) {
	s.eng = eng
	s.ready.Store(true)
	if s.listeners != nil && s.tcpAddr != "" {
		hasTCP := false
		for _, l := range s.listeners.Listeners() {
			if l.Name() == "tcp" {
				hasTCP = true
				break
			}
		}
		if !hasTCP {
			s.listeners.Register(&tcpTransportListener{addr: s.tcpAddr})
		}
	}
	go s.startHeartbeatLoop()
	return gnet.None
}

// Start boots up the gnet engine.
func (s *Server) Start() error {
	return gnet.Run(s, s.cfg.Addr,
		gnet.WithMulticore(s.cfg.Multicore),
		gnet.WithReusePort(s.cfg.ReusePort),
		gnet.WithTCPKeepAlive(s.cfg.TCPKeepAlive),
		gnet.WithTCPNoDelay(gnet.TCPNoDelay),
		gnet.WithReadBufferCap(16*1024),
		gnet.WithWriteBufferCap(16*1024),
	)
}

// OnOpen is called when a new socket connects.
func (s *Server) OnOpen(c gnet.Conn) (out []byte, action gnet.Action) {
	if !s.allowNewConn() {
		s.metrics.IncRateLimitDropped("conn")
		s.metrics.IncConnect("rejected")
		return nil, gnet.Close
	}
	s.metrics.IncConnActive("tcp")
	ctx := NewConnContext()
	ctx.connCounted.Store(true)
	ctx.conn = NewGnetClientConn(c)
	c.SetContext(ctx)
	s.unauthedConns.Store(c, ctx)
	return nil, gnet.None
}

// OnClose is called when a socket is disconnected.
func (s *Server) OnClose(c gnet.Conn, err error) (action gnet.Action) {
	s.unauthedConns.Delete(c)
	ctx, ok := c.Context().(*ConnContext)
	if ok && ctx != nil {
		s.closeClient(ctx, c.RemoteAddr().String(), err)
	}
	return gnet.None
}
func toGnetAction(act TransportAction) gnet.Action {
	if act == ActionClose {
		return gnet.Close
	}
	return gnet.None
}

// OnTraffic handles stream parsing and packet routing.
func (s *Server) OnTraffic(c gnet.Conn) (action gnet.Action) {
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
									// Zero-waste fast-path: match using stack scratch before any heap copy.
									// 0 subscribers => 0 heap allocations.
									// V3.1.1 subscribers => single lazy wire copy, zero topic/payload copies.
									s.metrics.IncMsgReceived(0)
									s.metrics.AddBytesReceived(totalLen)
									var subScratch [32]trie.Subscriber
									subs := s.router.MatchInto(topicStr, subScratch[:0], s.isClientOnline)
									if len(subs) > 0 {
										s.fastDispatchQoS0Matched(ctx, topicStr, payloadBytes, nil, buf[offset:offset+totalLen], subs)
									}
									offset += totalLen
									continue
								}

								ownedTopic := string(topicBytes)
								ownedPayload := append([]byte(nil), payloadBytes...)
								mutated := false

								// Idiomatic Go Pipeline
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
			if errors.Is(err, protocol.ErrPacketTooLarge) && ctx.IsAuthed() && protoLevel == protocol.V50 {
				connWrapper := ctx.conn
				if connWrapper == nil {
					connWrapper = NewGnetClientConn(c)
				}
				return toGnetAction(s.sendV5DisconnectAndClose(connWrapper, ctx, protocol.ReasonPacketTooLarge))
			}
			return gnet.Close
		}
		if consumed == 0 || pkt == nil {
			break
		}
		offset += consumed

		connWrapper := ctx.conn
		if connWrapper == nil {
			connWrapper = NewGnetClientConn(c)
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
