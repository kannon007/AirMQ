package server

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"sync"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

var quicBufferPool = sync.Pool{
	New: func() any {
		b := make([]byte, 64*1024)
		return &b
	},
}

// QUICConfig defines the configuration for the MQTT over QUIC UDP listener.
type QUICConfig struct {
	Addr            string        // UDP address to listen on (e.g. ":14567" or "0.0.0.0:14567")
	CertFile        string        // Path to TLS 1.3 certificate file (PEM)
	KeyFile         string        // Path to TLS 1.3 private key file (PEM)
	MaxIdleTimeout  time.Duration // QUIC connection idle timeout (default: 60s)
	KeepAlivePeriod time.Duration // QUIC ping keepalive period (default: 15s)
	Allow0RTT       bool          // Enable QUIC 0-RTT early data (default: false for replay safety)
	TLSConfig       *tls.Config   // Optional pre-configured TLS config (takes precedence over CertFile/KeyFile)
}

// QUICListener implements TransportListener for MQTT over QUIC (RFC 9000 over UDP).
type QUICListener struct {
	cfg        QUICConfig
	tlsConfig   *tls.Config
	quicConfig  *quic.Config
	listener    *quic.Listener
	dispatcher  PacketDispatcher
	stopCh      chan struct{}
	closeOnce   sync.Once
	wg          sync.WaitGroup
	activeConns sync.Map // *quic.Conn -> struct{}
}

// NewQUICListener creates a new QUIC UDP transport listener.
func NewQUICListener(cfg QUICConfig) (*QUICListener, error) {
	if cfg.Addr == "" {
		cfg.Addr = ":14567"
	}
	if cfg.MaxIdleTimeout <= 0 {
		cfg.MaxIdleTimeout = 60 * time.Second
	}
	if cfg.KeepAlivePeriod <= 0 {
		cfg.KeepAlivePeriod = 15 * time.Second
	}

	var tlsCfg *tls.Config
	if cfg.TLSConfig != nil {
		tlsCfg = cfg.TLSConfig.Clone()
	} else if cfg.CertFile != "" && cfg.KeyFile != "" {
		reloader, err := newCertReloader(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("quic: failed to load TLS certificate: %w", err)
		}
		tlsCfg = &tls.Config{
			GetCertificate: reloader.getCertificate,
		}
	} else {
		// Ephemeral in-memory TLS 1.3 certificate for testing / dev mode
		cert, err := generateSelfSignedQUICCert()
		if err != nil {
			return nil, fmt.Errorf("quic: failed to generate ephemeral TLS cert: %w", err)
		}
		tlsCfg = &tls.Config{
			Certificates: []tls.Certificate{cert},
		}
	}

	tlsCfg.MinVersion = tls.VersionTLS13
	// Support both standard MQTT over QUIC and draft ALPNs (e.g. EMQX 5.0 compatibility)
	tlsCfg.NextProtos = []string{"mqtt", "hq-29"}

	quicCfg := &quic.Config{
		MaxIdleTimeout:  cfg.MaxIdleTimeout,
		KeepAlivePeriod: cfg.KeepAlivePeriod,
		Allow0RTT:       cfg.Allow0RTT,
	}

	return &QUICListener{
		cfg:        cfg,
		tlsConfig:  tlsCfg,
		quicConfig: quicCfg,
		stopCh:     make(chan struct{}),
	}, nil
}

// Name returns the driver identifier.
func (ql *QUICListener) Name() string {
	return "quic"
}

// Protocol returns "udp".
func (ql *QUICListener) Protocol() string {
	return "udp"
}

// Addr returns the active listening address.
func (ql *QUICListener) Addr() net.Addr {
	if ql.listener != nil {
		return ql.listener.Addr()
	}
	return nil
}

// Start boots the UDP socket and starts accepting QUIC connections.
func (ql *QUICListener) Start(dispatcher PacketDispatcher) error {
	ql.dispatcher = dispatcher

	ln, err := quic.ListenAddr(ql.cfg.Addr, ql.tlsConfig, ql.quicConfig)
	if err != nil {
		return fmt.Errorf("quic: failed to listen on UDP %s: %w", ql.cfg.Addr, err)
	}
	ql.listener = ln

	ql.wg.Add(1)
	go ql.acceptLoop()

	log.Printf("[QUIC] MQTT over QUIC (UDP) listening on %s (ALPN: %v)", ql.listener.Addr(), ql.tlsConfig.NextProtos)
	return nil
}

// Stop gracefully terminates the listener and active sessions.
func (ql *QUICListener) Stop(ctx context.Context) error {
	ql.closeOnce.Do(func() {
		close(ql.stopCh)
		if ql.listener != nil {
			_ = ql.listener.Close()
		}
		ql.activeConns.Range(func(k, _ any) bool {
			if sess, ok := k.(*quic.Conn); ok {
				_ = sess.CloseWithError(0, "server shutting down")
			}
			return true
		})
	})

	done := make(chan struct{})
	go func() {
		ql.wg.Wait()
		close(done)
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

func (ql *QUICListener) handshakeTimeout() time.Duration {
	if srv, ok := ql.dispatcher.(*Server); ok && srv.cfg.HandshakeTimeout > 0 {
		return srv.cfg.HandshakeTimeout
	}
	return defaultHandshakeTimeout
}

func (ql *QUICListener) maxInboundSize(ctx *ConnContext) int {
	if srv, ok := ql.dispatcher.(*Server); ok {
		return srv.maxInboundSize(ctx)
	}
	return protocol.DefaultMaxPacketSize
}

func (ql *QUICListener) acceptLoop() {
	defer ql.wg.Done()

	for {
		sess, err := ql.listener.Accept(context.Background())
		if err != nil {
			select {
			case <-ql.stopCh:
				return
			default:
				log.Printf("[QUIC] Accept error: %v", err)
				select {
				case <-ql.stopCh:
					return
				case <-time.After(10 * time.Millisecond):
					continue
				}
			}
		}

		if srv, ok := ql.dispatcher.(*Server); ok {
			var remoteAddr string
			if sess.RemoteAddr() != nil {
				remoteAddr = sess.RemoteAddr().String()
			}
			if !srv.tryAcquireConn("quic", remoteAddr) {
				_ = sess.CloseWithError(0, "max connections exceeded")
				continue
			}
		}

		ql.wg.Add(1)
		go func(s *quic.Conn) {
			defer ql.wg.Done()
			ql.handleConnection(s)
		}(sess)
	}
}

func (ql *QUICListener) handleConnection(sess *quic.Conn) {
	ql.activeConns.Store(sess, struct{}{})
	defer ql.activeConns.Delete(sess)

	// Loop to accept streams.
	// In Single-Stream mode: first bidirectional stream carries all MQTT packets.
	// In Multi-Stream mode: additional streams (e.g. data streams) share the same connection context.
	connCtx := NewConnContext()
	connCtx.Transport = "quic"
	connCtx.IsTLS = true
	if cn, sans := extractCertIdentity(sess.ConnectionState().TLS.PeerCertificates); cn != "" || len(sans) > 0 {
		connCtx.SetCertIdentity(cn, sans)
	}
	var writeTimeout time.Duration = defaultWriteTimeout
	var maxPending int = defaultMaxPendingWrites
	var onOverflow func()
	if srv, ok := ql.dispatcher.(*Server); ok {
		connCtx.connCounted.Store(true)
		writeTimeout = srv.getWriteTimeout()
		maxPending = srv.maxPendingWriteBytes()
		onOverflow = func() {
			srv.metrics.IncRateLimitDropped("publish")
		}
	}

	var mainConn *quicClientConn
	var streamWG sync.WaitGroup
	var connErr error

	defer func() {
		if mainConn != nil {
			_ = mainConn.Close()
		} else {
			_ = sess.CloseWithError(0, "connection closed")
		}
		streamWG.Wait()
		ql.dispatcher.OnConnClosed(connCtx, sess.RemoteAddr().String(), connErr)
	}()

	hsTimeout := ql.handshakeTimeout()
	preAuthDeadline := connCtx.ConnectedAt.Add(hsTimeout)
	firstStream := true

	for {
		var acceptCtx context.Context
		var cancel context.CancelFunc
		if firstStream && !connCtx.IsAuthed() {
			acceptCtx, cancel = context.WithDeadline(context.Background(), preAuthDeadline)
		} else {
			acceptCtx = context.Background()
		}

		stream, err := sess.AcceptStream(acceptCtx)
		if cancel != nil {
			cancel()
		}
		if err != nil {
			connErr = err
			return
		}

		if firstStream {
			firstStream = false
			// Stream 0: Initial Control Stream
			mainConn = newQUICClientConn(sess, stream, writeTimeout, maxPending, onOverflow)
			streamWG.Add(1)
			go func(c *quicClientConn, ctx *ConnContext) {
				defer streamWG.Done()
				ql.handleStream(c, ctx, false)
			}(mainConn, connCtx)
		} else {
			// Reject secondary streams until Control Stream completes MQTT CONNECT authentication
			if !connCtx.IsAuthed() {
				stream.CancelRead(0)
				stream.CancelWrite(0)
				_ = stream.Close()
				continue
			}
			// Stream 1..N: Data Streams sharing existing session context
			streamConn := newQUICClientConn(sess, stream, writeTimeout, maxPending, onOverflow)
			streamWG.Add(1)
			go func(c *quicClientConn, ctx *ConnContext) {
				defer streamWG.Done()
				ql.handleStream(c, ctx, true)
			}(streamConn, connCtx)
		}
	}
}

func (ql *QUICListener) handleStream(clientConn *quicClientConn, ctx *ConnContext, isSecondary bool) {
	defer func() {
		if isSecondary {
			_ = clientConn.CloseStreamOnly()
		} else {
			_ = clientConn.Stream().Close()
		}
	}()
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[QUIC] Recovered from panic on stream from %s: %v", clientConn.RemoteAddr(), r)
			_ = clientConn.Close()
		}
	}()

	bufPtr := quicBufferPool.Get().(*[]byte)
	defer quicBufferPool.Put(bufPtr)

	rawBuf := *bufPtr
	var readBuf []byte
	hsTimeout := ql.handshakeTimeout()
	preAuthDeadline := ctx.ConnectedAt.Add(hsTimeout)

	for {
		select {
		case <-ql.stopCh:
			return
		case <-clientConn.Context().Done():
			return
		default:
		}

		keepAlive := ctx.GetKeepAlive()
		if !ctx.IsAuthed() {
			_ = clientConn.Stream().SetReadDeadline(preAuthDeadline)
		} else if keepAlive > 0 {
			timeout := (keepAlive * 3) / 2
			_ = clientConn.Stream().SetReadDeadline(time.Now().Add(timeout))
		} else {
			_ = clientConn.Stream().SetReadDeadline(time.Time{})
		}

		n, err := clientConn.Stream().Read(rawBuf)
		if err != nil {
			if (!ctx.IsAuthed() && !errors.Is(err, net.ErrClosed)) || (err != io.EOF && !errors.Is(err, net.ErrClosed)) {
				_ = clientConn.Close()
			}
			return
		}
		if n == 0 {
			continue
		}

		ctx.Touch()
		maxIn := ql.maxInboundSize(ctx)
		if len(readBuf)+n > maxIn*2 {
			log.Printf("[QUIC] Client %s exceeded max inbound buffer %d", clientConn.RemoteAddr(), maxIn)
			_ = clientConn.Close()
			return
		}
		readBuf = append(readBuf, rawBuf[:n]...)

		offset := 0
		for offset < len(readBuf) {
			curMaxIn := ql.maxInboundSize(ctx)
			pkt, consumed, err := protocol.DecodePacketLimit(readBuf[offset:], curMaxIn, ctx.GetProtocolLevel())
			if err != nil {
				log.Printf("[QUIC] Packet decode error from %s: %v", clientConn.RemoteAddr(), err)
				if srv, ok := ql.dispatcher.(*Server); ok {
					_ = srv.handleDecodeError(clientConn, ctx, err, readBuf[offset:])
				} else {
					_ = clientConn.Close()
				}
				return
			}
			if consumed == 0 || pkt == nil {
				if len(readBuf[offset:]) > curMaxIn {
					log.Printf("[QUIC] Packet from %s exceeded max inbound size %d", clientConn.RemoteAddr(), curMaxIn)
					_ = clientConn.Close()
					return
				}
				break
			}
			offset += consumed

			action := ql.dispatcher.ProcessPacket(clientConn, ctx, pkt)
			if action == ActionClose {
				_ = clientConn.Close()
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

// generateSelfSignedQUICCert creates a local in-memory self-signed certificate for dev and tests.
func generateSelfSignedQUICCert() (tls.Certificate, error) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return tls.Certificate{}, err
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			CommonName:   "localhost",
			Organization: []string{"MQTT Broker QUIC"},
		},
		NotBefore:             time.Now().Add(-1 * time.Hour),
		NotAfter:              time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		return tls.Certificate{}, err
	}

	return tls.Certificate{
		Certificate: [][]byte{certDER},
		PrivateKey:  priv,
	}, nil
}
