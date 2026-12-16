package edge

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

const (
	// streamWindow is how many bytes of one call the edge takes in, in each
	// direction, that the other side has not yet read: the flow-control
	// window it gives each stream, from the apps' side and from the backends'
	// alike. It is all of a call's body the edge ever holds (besides the copy
	// buffers, see the package doc), so a slow reader costs this much and no
	// more. It is the 64 KB grpc-go itself starts a stream with, which within
	// one region (a round trip of a millisecond or so) is tens of megabytes a
	// second per call. Go's own defaults are 1 MB from a client and 4 MB from
	// a server.
	streamWindow = 64 << 10

	// maxReadFrameSize is the largest HTTP/2 frame the edge accepts, the
	// protocol's minimum: a connection's read buffer grows to the largest
	// frame it has seen.
	maxReadFrameSize = 16 << 10

	// maxSentFrameSize is the largest HTTP/2 frame the edge sends to an
	// endpoint, whatever larger one the endpoint takes: also the protocol's
	// minimum, and what grpc-go takes. Go's client holds a buffer of this size
	// for every open call (see settingsConn).
	maxSentFrameSize = 16 << 10

	// maxHeaderBytes bounds the headers of a request and of a response, and
	// the trailers. An Application Load Balancer takes 64 KB of headers, so
	// this refuses nothing that reaches the edge today.
	maxHeaderBytes = 128 << 10

	// writeStallTimeout closes a connection whose peer has taken no byte of
	// what is waiting to be sent for this long, however many calls it
	// carries. Flow control keeps a slow reader of one call from ever causing
	// it, so it means the peer is gone.
	writeStallTimeout = 30 * time.Second
)

// connDialer opens HTTP/2 connections to one endpoint.
type connDialer struct {
	address   string
	tls       *tls.Config // nil for plaintext
	dialer    net.Dialer  // its default TCP keepalive is what notices a dead peer
	transport *http.Transport
}

// newConnDialer returns the dialer for an endpoint. tlsBase is what the TLS
// configuration starts from, or nil for Go's defaults.
func newConnDialer(endpoint EndpointConfig, tlsBase *tls.Config) *connDialer {
	d := &connDialer{address: endpoint.Address}
	if endpoint.TLS {
		d.tls = &tls.Config{MinVersion: tls.VersionTLS12}
		if tlsBase != nil {
			d.tls = tlsBase.Clone()
		}
		if d.tls.ServerName == "" {
			d.tls.ServerName, _, _ = net.SplitHostPort(endpoint.Address)
		}
		d.tls.NextProtos = []string{"h2"}
	}

	// The transport is only used to turn a connection this dialer opened into
	// an HTTP/2 client connection (see dial), never to send a request: it has
	// no pool, no proxy and no retries. It is told the connection is
	// plaintext, since any TLS is already done by then.
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	d.transport = &http.Transport{
		Protocols: protocols,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			conn, ok := ctx.Value(dialedConnKey{}).(net.Conn)
			if !ok {
				return nil, errors.New("no connection to use")
			}
			return conn, nil
		},
		// Otherwise the transport would ask for gzip and decode it, changing
		// headers and bodies.
		DisableCompression:     true,
		MaxResponseHeaderBytes: maxHeaderBytes,
		HTTP2: &http.HTTP2Config{
			MaxReceiveBufferPerStream: streamWindow,
			MaxReadFrameSize:          maxReadFrameSize,
			WriteByteTimeout:          writeStallTimeout,
		},
	}
	return d
}

type dialedConnKey struct{}

type endpointConn struct {
	*http.ClientConn
	goAway <-chan struct{}
}

// dial opens a connection and waits for the peer's settings, so that the
// limit it announces on streams is known before the first call is placed:
// until then Go would allow 100, and calls over a lower limit would wait
// behind one another.
func (d *connDialer) dial(ctx context.Context) (*endpointConn, error) {
	conn, err := d.dialer.DialContext(ctx, "tcp", d.address)
	if err != nil {
		return nil, err
	}
	if d.tls != nil {
		tlsConn := tls.Client(conn, d.tls)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			conn.Close()
			return nil, fmt.Errorf("tls handshake: %w", err)
		}
		if tlsConn.ConnectionState().NegotiatedProtocol != "h2" {
			tlsConn.Close()
			return nil, errors.New("tls handshake: the peer does not speak http/2")
		}
		conn = tlsConn
	}

	goAway := make(chan struct{})
	settings := &settingsConn{Conn: conn, received: make(chan struct{}), goAway: goAway}
	cc, err := d.transport.NewClientConn(context.WithValue(ctx, dialedConnKey{}, net.Conn(settings)), "http", d.address)
	if err != nil {
		settings.Close()
		return nil, fmt.Errorf("http/2 handshake: %w", err)
	}
	select {
	case <-settings.received:
	case <-ctx.Done():
		cc.Close()
		return nil, fmt.Errorf("http/2 handshake: %w", ctx.Err())
	}
	if err := cc.Err(); err != nil {
		cc.Close()
		return nil, fmt.Errorf("http/2 handshake: %w", err)
	}
	return &endpointConn{cc, goAway}, nil
}

// settingsConn is the connection Go's HTTP/2 client reads a server's frames
// from. It signals the first complete GOAWAY even if a full
// connection's available stream count doesn't change.
//
// It signals when the first settings take effect. A server's first frame is its
// settings, and the client reads a connection from one goroutine, a frame at
// a time, through a buffer it refills only when it needs bytes it doesn't
// have: so once the first frame has been handed over whole, its next read
// means it has dealt with it.
//
// And it lowers the largest frame the server says it takes to maxSentFrameSize,
// whenever the server says so. The client gives every call in progress a
// buffer of that size for as long as the app can still send on it, so an
// endpoint could otherwise make each idle stream hold up to 512 KB. Sending
// smaller frames than the server takes is always allowed.
type settingsConn struct {
	net.Conn

	// received is closed once the first settings are in effect, or once the
	// connection is closed, which the client does to one it can't use.
	received     chan struct{}
	receivedOnce sync.Once
	closeOnce    sync.Once
	closeErr     error

	// Touched only by Read, which only the client's read loop calls.
	goAway     chan struct{} // closed on the first GOAWAY, then cleared
	settled    bool          // received is closed, or about to be
	frames     int           // handed over whole
	header     [9]byte       // the current frame's
	headerRead int
	offset     int     // in the current frame's payload
	setting    [2]byte // the identifier of the setting being read
}

const (
	goAwayFrame         = 0x7
	settingsFrame       = 0x4
	settingsAck         = 0x1
	maxFrameSizeSetting = 0x5
	settingSize         = 6 // an identifier of 2 bytes and a value of 4
)

func (c *settingsConn) Read(p []byte) (int, error) {
	if !c.settled && c.frames > 0 {
		c.settled = true
		c.receivedOnce.Do(func() { close(c.received) })
	}
	n, err := c.Conn.Read(p)
	c.follow(p[:n])
	return n, err
}

func (c *settingsConn) Close() error {
	defer c.receivedOnce.Do(func() { close(c.received) })
	// The transport and pool can close concurrently. Both must wait for
	// the descriptor to be released before the pool can open another.
	c.closeOnce.Do(func() { c.closeErr = c.Conn.Close() })
	return c.closeErr
}

// follow keeps track of the frames in what is about to be handed to the
// client, which can start and end anywhere in one, and edits the settings.
func (c *settingsConn) follow(p []byte) {
	for len(p) > 0 {
		if c.headerRead < len(c.header) {
			n := copy(c.header[c.headerRead:], p)
			c.headerRead += n
			p = p[n:]
			if c.headerRead < len(c.header) {
				return
			}
		}
		length := int(c.header[0])<<16 | int(c.header[1])<<8 | int(c.header[2])
		payload := p[:min(len(p), length-c.offset)]
		if c.header[3] == settingsFrame && c.header[4]&settingsAck == 0 {
			c.lowerFrameSize(payload)
		}
		c.offset += len(payload)
		p = p[len(payload):]
		if c.offset == length {
			if c.goAway != nil && c.header[3] == goAwayFrame && length >= 8 && binary.BigEndian.Uint32(c.header[5:])&0x7fffffff == 0 {
				close(c.goAway)
				c.goAway = nil
			}
			c.frames++
			c.headerRead, c.offset = 0, 0
		}
	}
}

// lowerFrameSize writes maxSentFrameSize over the value of every setting in
// payload that is the largest frame size. No valid value is lower.
func (c *settingsConn) lowerFrameSize(payload []byte) {
	var value [4]byte
	binary.BigEndian.PutUint32(value[:], maxSentFrameSize)
	for i := range payload {
		switch at := (c.offset + i) % settingSize; {
		case at < len(c.setting):
			c.setting[at] = payload[i]
		case binary.BigEndian.Uint16(c.setting[:]) == maxFrameSizeSetting:
			payload[i] = value[at-len(c.setting)]
		}
	}
}
