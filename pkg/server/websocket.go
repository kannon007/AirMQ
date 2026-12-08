package server

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/kannon007/AirMQ/pkg/metrics"
	"github.com/kannon007/AirMQ/pkg/protocol"
)

// WSConfig defines the WebSocket listener parameters.
type WSConfig struct {
	Addr           string   // e.g. ":8083"
	Path           string   // e.g. "/mqtt" (defaults to "/mqtt")
	CertFile       string   // Optional, for WSS
	KeyFile        string   // Optional, for WSS
	AllowedOrigins []string // Optional origin allowlist (empty allows all)
	ExposeMetrics  bool     // Expose /metrics on the WebSocket HTTP listener (default false)
}

// wsClientConn wraps a *websocket.Conn with a bounded non-blocking asyncWriter.
type wsClientConn struct {
	conn   *websocket.Conn
	addr   net.Addr
	writer *asyncWriter
}

func newWSClientConn(conn *websocket.Conn, writeTimeout time.Duration, maxPending int, onOverflow func()) *wsClientConn {
	if writeTimeout <= 0 {
		writeTimeout = defaultWriteTimeout
	}
	wc := &wsClientConn{
		conn: conn,
		addr: conn.UnderlyingConn().RemoteAddr(),
	}
	wc.writer = newAsyncWriter(
		maxPending,
		func(b []byte, isFinal bool) error {
			wt := writeTimeout
			if isFinal {
				wt = takeoverWriteTimeout
			}
			_ = conn.SetWriteDeadline(time.Now().Add(wt))
			return conn.WriteMessage(websocket.BinaryMessage, b)
		},
		func() error {
			return conn.Close()
		},
		onOverflow,
	)
	return wc
}

func (w *wsClientConn) Write(b []byte) (int, error) {
	return w.writer.Write(b)
}

func (w *wsClientConn) WriteAndClose(b []byte) error {
	return w.writer.WriteAndClose(b)
}

func (w *wsClientConn) Close() error {
	return w.writer.Close()
}

func (w *wsClientConn) RemoteAddr() net.Addr {
	return w.addr
}

// WSServer represents a running WebSocket HTTP server.
type WSServer struct {
	server           *Server
	cfg              WSConfig
	httpServer       *http.Server
	listener         net.Listener
	stopCh           chan struct{}
	wg               sync.WaitGroup
	activeConns      sync.Map // ClientConn -> struct{}
	handshakeTimeout time.Duration
}

func (ws *WSServer) getHandshakeTimeout() time.Duration {
	if ws.handshakeTimeout > 0 {
		return ws.handshakeTimeout
	}
	return defaultHandshakeTimeout
}

type wsTransportListener struct {
	ws *WSServer
}

func (l *wsTransportListener) Name() string { return "ws" }
func (l *wsTransportListener) Protocol() string {
	if l.ws != nil && l.ws.cfg.CertFile != "" && l.ws.cfg.KeyFile != "" {
		return "wss"
	}
	return "ws"
}
func (l *wsTransportListener) Addr() net.Addr {
	if l.ws == nil || l.ws.listener == nil {
		return nil
	}
	return l.ws.listener.Addr()
}
func (l *wsTransportListener) Start(_ PacketDispatcher) error { return nil }
func (l *wsTransportListener) Stop(ctx context.Context) error {
	if l.ws == nil {
		return nil
	}
	return l.ws.Stop(ctx)
}

func isOriginAllowed(origin string, allowed []string) bool {
	if len(allowed) == 0 || origin == "" {
		return true
	}
	for _, a := range allowed {
		if a == "*" || strings.EqualFold(a, origin) {
			return true
		}
	}
	return false
}

func hasMQTTSubprotocol(r *http.Request) bool {
	for _, p := range websocket.Subprotocols(r) {
		if p == "mqtt" || p == "mqttv3.1" {
			return true
		}
	}
	return false
}

// StartWS starts an HTTP server serving MQTT over WebSocket.
func (s *Server) StartWS(cfg WSConfig) (*WSServer, error) {
	if cfg.Path == "" {
		cfg.Path = "/mqtt"
	}

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on WS addr %s: %w", cfg.Addr, err)
	}

	allowedOrigins := append([]string(nil), cfg.AllowedOrigins...)
	upgrader := websocket.Upgrader{
		Subprotocols: []string{"mqtt", "mqttv3.1"},
		CheckOrigin: func(r *http.Request) bool {
			return isOriginAllowed(r.Header.Get("Origin"), allowedOrigins)
		},
		ReadBufferSize:  64 * 1024,
		WriteBufferSize: 64 * 1024,
	}

	mux := http.NewServeMux()
	wsServer := &WSServer{
		server:           s,
		cfg:              cfg,
		listener:         ln,
		stopCh:           make(chan struct{}),
		handshakeTimeout: s.cfg.HandshakeTimeout,
	}

	handler := func(w http.ResponseWriter, r *http.Request) {
		// Enforce MaxConnections + rate limiter BEFORE WebSocket upgrade
		if !wsServer.server.tryAcquireConn("ws", r.RemoteAddr) {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}
		// [MQTT-6.0.0-3]: Client MUST include "mqtt" or "mqttv3.1" in Sec-WebSocket-Protocol
		if !hasMQTTSubprotocol(r) {
			wsServer.server.metrics.DecConnActive("ws")
			http.Error(w, "missing mqtt websocket subprotocol", http.StatusBadRequest)
			return
		}
		wsConn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			wsServer.server.metrics.DecConnActive("ws")
			log.Printf("WS upgrade failed from %s: %v", r.RemoteAddr, err)
			return
		}
		wsServer.serveWSConn(wsConn)
	}

	mux.HandleFunc(cfg.Path, handler)
	if cfg.ExposeMetrics {
		mux.Handle("/metrics", s.metrics.Handler())
	}
	mux.Handle("/healthz", metrics.LivenessHandler())
	mux.Handle("/readyz", metrics.ReadinessHandler(s.isReady))

	httpSrv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 * 1024,
	}
	wsServer.httpServer = httpSrv
	s.wsServer = wsServer
	if s.listeners != nil {
		s.listeners.Register(&wsTransportListener{ws: wsServer})
	}
	s.ensureBackgroundLoops()
	s.markReady()

	go func() {
		var serveErr error
		if cfg.CertFile != "" && cfg.KeyFile != "" {
			serveErr = httpSrv.ServeTLS(ln, cfg.CertFile, cfg.KeyFile)
		} else {
			serveErr = httpSrv.Serve(ln)
		}
		if serveErr != nil && serveErr != http.ErrServerClosed {
			log.Printf("WS HTTP server error: %v", serveErr)
		}
	}()

	return wsServer, nil
}

// Addr returns the actual listening address (useful for ephemeral ports in tests).
func (ws *WSServer) Addr() net.Addr {
	return ws.listener.Addr()
}

// Stop gracefully shuts down the WebSocket server.
func (ws *WSServer) Stop(ctx context.Context) error {
	select {
	case <-ws.stopCh:
		return nil
	default:
		close(ws.stopCh)
	}
	ws.activeConns.Range(func(k, _ any) bool {
		if c, ok := k.(ClientConn); ok {
			_ = c.Close()
		}
		return true
	})
	err := ws.httpServer.Shutdown(ctx)
	ws.wg.Wait()
	return err
}

func (ws *WSServer) serveWSConn(c *websocket.Conn) {
	ws.wg.Add(1)
	defer ws.wg.Done()

	ctx := NewConnContext()
	ctx.Transport = "ws"
	ctx.connCounted.Store(true)
	clientConn := newWSClientConn(
		c,
		ws.server.getWriteTimeout(),
		ws.server.maxPendingWriteBytes(),
		func() {
			ws.server.metrics.IncRateLimitDropped("publish")
		},
	)
	ws.activeConns.Store(clientConn, struct{}{})

	var connErr error
	defer func() {
		ws.activeConns.Delete(clientConn)
		ws.server.closeClient(ctx, clientConn.RemoteAddr().String(), connErr)
		_ = clientConn.Close()
	}()
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[WS] Recovered from panic for client %s (%s): %v", ctx.ClientID, clientConn.RemoteAddr(), r)
			connErr = fmt.Errorf("panic: %v", r)
		}
	}()

	hsTimeout := ws.getHandshakeTimeout()
	preAuthDeadline := ctx.ConnectedAt.Add(hsTimeout)
	var readBuf []byte
	for {
		select {
		case <-ws.stopCh:
			return
		default:
		}

		maxIn := ws.server.maxInboundSize(ctx)
		c.SetReadLimit(int64(maxIn))

		keepAlive := ctx.GetKeepAlive()
		if !ctx.IsAuthed() {
			_ = c.SetReadDeadline(preAuthDeadline)
		} else if keepAlive > 0 {
			timeout := (keepAlive * 3) / 2
			_ = c.SetReadDeadline(time.Now().Add(timeout))
		} else {
			_ = c.SetReadDeadline(time.Time{})
		}

		messageType, payload, err := c.ReadMessage()
		if err != nil {
			if err != io.EOF && !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				connErr = err
			}
			return
		}

		// [MQTT-6.0.0-1]: MQTT Control Packets MUST be sent in WebSocket binary data frames
		if messageType != websocket.BinaryMessage {
			log.Printf("WS client %s sent non-binary WebSocket frame (%d), closing", ctx.ClientID, messageType)
			return
		}

		ctx.Touch()
		if len(readBuf)+len(payload) > maxIn*2 {
			log.Printf("WS client %s buffer exceeded max inbound size", ctx.ClientID)
			return
		}
		readBuf = append(readBuf, payload...)

		offset := 0
		for offset < len(readBuf) {
			curMaxIn := ws.server.maxInboundSize(ctx)
			pkt, consumed, err := protocol.DecodePacketLimit(readBuf[offset:], curMaxIn, ctx.GetProtocolLevel())
			if err != nil {
				log.Printf("WS client %s packet decode error: %v", ctx.ClientID, err)
				_ = ws.server.handleDecodeError(clientConn, ctx, err, readBuf[offset:])
				return
			}
			if consumed == 0 || pkt == nil {
				if len(readBuf[offset:]) > curMaxIn {
					log.Printf("WS client %s exceeded max inbound size %d", ctx.ClientID, curMaxIn)
					return
				}
				break
			}
			offset += consumed

			act := ws.server.handlePacket(clientConn, ctx, pkt)
			if act == ActionClose {
				return
			}
		}

		if offset > 0 {
			remaining := len(readBuf) - offset
			if remaining == 0 {
				readBuf = readBuf[:0]
			} else {
				copy(readBuf, readBuf[offset:])
				readBuf = readBuf[:remaining]
			}
		}
	}
}
