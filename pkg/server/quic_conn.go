package server

import (
	"context"
	"net"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
)

// quicClientConn wraps a QUIC Connection and its Stream with a bounded non-blocking asyncWriter.
// Supports dynamic Connection Migration: RemoteAddr() dynamically queries the active UDP path.
type quicClientConn struct {
	sess       *quic.Conn
	stream     *quic.Stream
	closed     atomic.Bool
	streamOnly atomic.Bool
	ctx        context.Context
	cancel     context.CancelFunc
	writer     *asyncWriter
}

// NewQUICClientConn creates a thread-safe ClientConn from a QUIC connection and stream.
func NewQUICClientConn(sess *quic.Conn, stream *quic.Stream) *quicClientConn {
	return newQUICClientConn(sess, stream, defaultWriteTimeout, defaultMaxPendingWrites, nil)
}

func newQUICClientConn(sess *quic.Conn, stream *quic.Stream, writeTimeout time.Duration, maxPending int, onOverflow func()) *quicClientConn {
	if writeTimeout <= 0 {
		writeTimeout = defaultWriteTimeout
	}
	ctx, cancel := context.WithCancel(context.Background())
	q := &quicClientConn{
		sess:   sess,
		stream: stream,
		ctx:    ctx,
		cancel: cancel,
	}
	q.writer = newAsyncWriter(
		maxPending,
		func(b []byte, isFinal bool) error {
			wt := writeTimeout
			if isFinal {
				wt = takeoverWriteTimeout
			}
			if q.closed.Load() {
				return net.ErrClosed
			}
			_ = q.stream.SetWriteDeadline(time.Now().Add(wt))
			_, err := q.stream.Write(b)
			return err
		},
		func() error {
			if q.closed.CompareAndSwap(false, true) {
				q.cancel()
				if q.streamOnly.Load() {
					return q.stream.Close()
				}
				// Cancel write and close session immediately without waiting on an in-flight
				// blocked stream.Write, so slow-consumer eviction never stalls callers.
				q.stream.CancelWrite(0)
				_ = q.stream.Close()
				return q.sess.CloseWithError(0, "client disconnected")
			}
			return nil
		},
		onOverflow,
	)
	return q
}

func (q *quicClientConn) Write(b []byte) (int, error) {
	return q.writer.Write(b)
}

func (q *quicClientConn) WriteAndClose(b []byte) error {
	return q.writer.WriteAndClose(b)
}

// Close terminates the stream and signals cancellation to reading goroutines.
func (q *quicClientConn) Close() error {
	return q.writer.Close()
}

// CloseStreamOnly gracefully flushes pending writes, stops the asyncWriter goroutine,
// and closes only this QUIC stream without tearing down the underlying QUIC session.
func (q *quicClientConn) CloseStreamOnly() error {
	q.streamOnly.Store(true)
	return q.writer.WriteAndClose(nil)
}

// RemoteAddr returns the current active UDP endpoint of the QUIC client.
// Supports QUIC Connection Migration: when client switches between 4G/5G/Wi-Fi,
// this immediately returns the newly validated UDP address.
func (q *quicClientConn) RemoteAddr() net.Addr {
	return q.sess.RemoteAddr()
}

// Stream returns the underlying QUIC bidirectional stream.
func (q *quicClientConn) Stream() *quic.Stream {
	return q.stream
}

// Connection returns the underlying QUIC session.
func (q *quicClientConn) Connection() *quic.Conn {
	return q.sess
}

// Context returns the connection cancellation context.
func (q *quicClientConn) Context() context.Context {
	return q.ctx
}
