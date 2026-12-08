package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"sync"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

const (
	defaultHandshakeTimeout = 10 * time.Second
	defaultWriteTimeout     = 5 * time.Second
	takeoverWriteTimeout    = 2 * time.Second
)

type certReloader struct {
	certFile    string
	keyFile     string
	mu          sync.RWMutex
	cert        *tls.Certificate
	certModTime time.Time
	keyModTime  time.Time
}

func newCertReloader(certFile, keyFile string) (*certReloader, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	var cMod, kMod time.Time
	if info, err := os.Stat(certFile); err == nil {
		cMod = info.ModTime()
	}
	if info, err := os.Stat(keyFile); err == nil {
		kMod = info.ModTime()
	}
	return &certReloader{
		certFile:    certFile,
		keyFile:     keyFile,
		cert:        &cert,
		certModTime: cMod,
		keyModTime:  kMod,
	}, nil
}

func (r *certReloader) getCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	var cMod, kMod time.Time
	if info, err := os.Stat(r.certFile); err == nil {
		cMod = info.ModTime()
	}
	if info, err := os.Stat(r.keyFile); err == nil {
		kMod = info.ModTime()
	}

	r.mu.RLock()
	cached := r.cert
	unchanged := cached != nil && cMod.Equal(r.certModTime) && kMod.Equal(r.keyModTime)
	r.mu.RUnlock()
	if unchanged {
		return cached, nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cert != nil && cMod.Equal(r.certModTime) && kMod.Equal(r.keyModTime) {
		return r.cert, nil
	}
	cert, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		if r.cert != nil {
			log.Printf("[TLS] Failed to hot-reload certificate (%s), keeping previous cert: %v", r.certFile, err)
			return r.cert, nil
		}
		return nil, err
	}
	r.cert = &cert
	r.certModTime = cMod
	r.keyModTime = kMod
	return r.cert, nil
}

func extractCertIdentity(certs []*x509.Certificate) (cn string, sans []string) {
	if len(certs) == 0 || certs[0] == nil {
		return "", nil
	}
	leaf := certs[0]
	cn = leaf.Subject.CommonName
	if len(leaf.DNSNames) > 0 || len(leaf.URIs) > 0 {
		sans = make([]string, 0, len(leaf.DNSNames)+len(leaf.URIs))
		sans = append(sans, leaf.DNSNames...)
		for _, u := range leaf.URIs {
			if u != nil {
				sans = append(sans, u.String())
			}
		}
	}
	return cn, sans
}

// TLSConfig defines the TLS server parameters.
type TLSConfig struct {
	Addr              string // e.g. ":8883"
	CertFile          string // Path to broker cert.pem
	KeyFile           string // Path to broker key.pem
	ClientCAFile      string // Path to client CA cert.pem for mTLS (optional)
	RequireClientCert bool   // Whether to require and verify client cert
}

// tlsClientConn wraps a net.Conn (such as *tls.Conn) with a bounded non-blocking asyncWriter.
type tlsClientConn struct {
	conn   net.Conn
	writer *asyncWriter
}

func newTLSClientConn(conn net.Conn, writeTimeout time.Duration, maxPending int, onOverflow func()) *tlsClientConn {
	if writeTimeout <= 0 {
		writeTimeout = defaultWriteTimeout
	}
	tc := &tlsClientConn{conn: conn}
	tc.writer = newAsyncWriter(
		maxPending,
		func(b []byte, isFinal bool) error {
			wt := writeTimeout
			if isFinal {
				wt = takeoverWriteTimeout
			}
			_ = conn.SetWriteDeadline(time.Now().Add(wt))
			_, err := conn.Write(b)
			return err
		},
		func() error {
			return conn.Close()
		},
		onOverflow,
	)
	return tc
}

func (t *tlsClientConn) Write(b []byte) (int, error) {
	return t.writer.Write(b)
}

func (t *tlsClientConn) WriteAndClose(b []byte) error {
	return t.writer.WriteAndClose(b)
}

func (t *tlsClientConn) Close() error {
	return t.writer.Close()
}

func (t *tlsClientConn) RemoteAddr() net.Addr {
	return t.conn.RemoteAddr()
}

// TLSServer manages a running TLS listener.
type TLSServer struct {
	server           *Server
	listener         net.Listener
	stopCh           chan struct{}
	wg               sync.WaitGroup
	activeConns      sync.Map // ClientConn -> struct{}
	handshakeTimeout time.Duration
}

func (ts *TLSServer) getHandshakeTimeout() time.Duration {
	if ts.handshakeTimeout > 0 {
		return ts.handshakeTimeout
	}
	return defaultHandshakeTimeout
}

type tlsTransportListener struct {
	ts *TLSServer
}

func (l *tlsTransportListener) Name() string     { return "tls" }
func (l *tlsTransportListener) Protocol() string { return "tls" }
func (l *tlsTransportListener) Addr() net.Addr {
	if l.ts == nil || l.ts.listener == nil {
		return nil
	}
	return l.ts.listener.Addr()
}
func (l *tlsTransportListener) Start(_ PacketDispatcher) error { return nil }
func (l *tlsTransportListener) Stop(_ context.Context) error {
	if l.ts == nil {
		return nil
	}
	return l.ts.Stop()
}

// StartTLS initializes and starts the TLS listener using file paths.
func (s *Server) StartTLS(cfg TLSConfig) (*TLSServer, error) {
	reloader, err := newCertReloader(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load TLS key pair: %w", err)
	}

	tlsCfg := &tls.Config{
		GetCertificate: reloader.getCertificate,
		MinVersion:     tls.VersionTLS12,
		NextProtos:     []string{"mqtt"},
	}

	if cfg.ClientCAFile != "" {
		caData, err := os.ReadFile(cfg.ClientCAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read client CA file: %w", err)
		}
		caPool := x509.NewCertPool()
		if !caPool.AppendCertsFromPEM(caData) {
			return nil, fmt.Errorf("failed to parse client CA certificates")
		}
		tlsCfg.ClientCAs = caPool
		if cfg.RequireClientCert {
			tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		} else {
			tlsCfg.ClientAuth = tls.VerifyClientCertIfGiven
		}
	}

	return s.StartTLSWithConfig(cfg.Addr, tlsCfg)
}

// StartTLSWithConfig initializes and starts the TLS listener with a pre-configured *tls.Config.
func (s *Server) StartTLSWithConfig(addr string, tlsCfg *tls.Config) (*TLSServer, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on TLS addr %s: %w", addr, err)
	}

	tlsLn := tls.NewListener(ln, tlsCfg)
	ts := &TLSServer{
		server:           s,
		listener:         tlsLn,
		stopCh:           make(chan struct{}),
		handshakeTimeout: s.cfg.HandshakeTimeout,
	}

	s.tlsServer = ts
	if s.listeners != nil {
		s.listeners.Register(&tlsTransportListener{ts: ts})
	}
	s.ensureBackgroundLoops()
	s.markReady()

	ts.wg.Add(1)
	go ts.serve()

	return ts, nil
}

// Stop gracefully shuts down the TLS listener and waits for active connections.
func (ts *TLSServer) Stop() error {
	select {
	case <-ts.stopCh:
		return nil
	default:
		close(ts.stopCh)
	}
	err := ts.listener.Close()
	ts.activeConns.Range(func(k, _ any) bool {
		if c, ok := k.(ClientConn); ok {
			_ = c.Close()
		}
		return true
	})
	ts.wg.Wait()
	return err
}

// Addr returns the actual listening address (useful for ephemeral ports in tests).
func (ts *TLSServer) Addr() net.Addr {
	return ts.listener.Addr()
}

func (ts *TLSServer) serve() {
	defer ts.wg.Done()
	for {
		conn, err := ts.listener.Accept()
		if err != nil {
			select {
			case <-ts.stopCh:
				return
			default:
				log.Printf("TLS accept error: %v", err)
				select {
				case <-ts.stopCh:
					return
				case <-time.After(10 * time.Millisecond):
					continue
				}
			}
		}

		// Enforce MaxConnections + rate limiter + active conn counter BEFORE TLS handshake
		var remoteAddr string
		if conn.RemoteAddr() != nil {
			remoteAddr = conn.RemoteAddr().String()
		}
		if !ts.server.tryAcquireConn("tls", remoteAddr) {
			_ = conn.Close()
			continue
		}

		ts.wg.Add(1)
		go func(rawConn net.Conn) {
			defer ts.wg.Done()
			ts.handleConn(rawConn)
		}(conn)
	}
}

func (ts *TLSServer) handleConn(rawConn net.Conn) {
	ctx := NewConnContext()
	ctx.IsTLS = true
	ctx.Transport = "tls"
	ctx.connCounted.Store(true)

	tlsConn, ok := rawConn.(*tls.Conn)
	if !ok {
		ts.server.releaseConnMetric(ctx)
		_ = rawConn.Close()
		return
	}

	hsTimeout := ts.getHandshakeTimeout()
	preAuthDeadline := ctx.ConnectedAt.Add(hsTimeout)
	_ = rawConn.SetDeadline(preAuthDeadline)

	// Perform TLS handshake within the absolute pre-auth deadline
	if err := tlsConn.Handshake(); err != nil {
		log.Printf("TLS handshake failed from %s: %v", rawConn.RemoteAddr(), err)
		ts.server.releaseConnMetric(ctx)
		_ = rawConn.Close()
		return
	}
	_ = rawConn.SetDeadline(time.Time{})

	// Extract mTLS client certificate Subject Common Name and SANs if available
	state := tlsConn.ConnectionState()
	if cn, sans := extractCertIdentity(state.PeerCertificates); cn != "" || len(sans) > 0 {
		ctx.SetCertIdentity(cn, sans)
	}

	clientConn := newTLSClientConn(
		rawConn,
		ts.server.getWriteTimeout(),
		ts.server.maxPendingWriteBytes(),
		func() {
			ts.server.metrics.IncRateLimitDropped("publish")
		},
	)
	ts.activeConns.Store(clientConn, struct{}{})

	var connErr error
	defer func() {
		ts.activeConns.Delete(clientConn)
		ts.server.closeClient(ctx, rawConn.RemoteAddr().String(), connErr)
		_ = clientConn.Close()
	}()
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[TLS] Recovered from panic for client %s (%s): %v", ctx.ClientID, rawConn.RemoteAddr(), r)
			connErr = fmt.Errorf("panic: %v", r)
		}
	}()

	buf := make([]byte, 64*1024)
	var readBuf []byte

	for {
		select {
		case <-ts.stopCh:
			return
		default:
		}

		keepAlive := ctx.GetKeepAlive()
		if !ctx.IsAuthed() {
			_ = rawConn.SetReadDeadline(preAuthDeadline)
		} else if keepAlive > 0 {
			timeout := (keepAlive * 3) / 2
			_ = rawConn.SetReadDeadline(time.Now().Add(timeout))
		} else {
			_ = rawConn.SetReadDeadline(time.Time{})
		}

		n, err := rawConn.Read(buf)
		if err != nil {
			if err != io.EOF {
				connErr = err
			}
			return
		}
		if n == 0 {
			continue
		}

		ctx.Touch()
		readBuf = append(readBuf, buf[:n]...)

		offset := 0
		for offset < len(readBuf) {
			maxIn := ts.server.maxInboundSize(ctx)
			pkt, consumed, err := protocol.DecodePacketLimit(readBuf[offset:], maxIn, ctx.GetProtocolLevel())
			if err != nil {
				log.Printf("TLS client %s packet decode error: %v", ctx.ClientID, err)
				_ = ts.server.handleDecodeError(clientConn, ctx, err, readBuf[offset:])
				return
			}
			if consumed == 0 || pkt == nil {
				if len(readBuf[offset:]) > maxIn {
					log.Printf("TLS client %s exceeded max inbound size %d", ctx.ClientID, maxIn)
					return
				}
				break
			}
			offset += consumed

			act := ts.server.handlePacket(clientConn, ctx, pkt)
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
