package edge

import (
	"bufio"
	"io"
	"net"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

const clientPreface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"

// The HTTP/2 frames wireConn knows.
const (
	frameData    = 0x0
	frameHeaders = 0x1
	frameReset   = 0x3
	framePing    = 0x6

	flagEndStream = 0x1
)

// wireListener is a backend's listener that reads the HTTP/2 frames going
// over its connections, so tests see what the backend itself does: how many
// streams each connection carried at once.
type wireListener struct {
	net.Listener

	// dropPings hides the client's PING frames from the backend, which then
	// never answers one, as a load balancer may not.
	dropPings bool

	// blind leaves connections alone, for ones whose frames TLS hides.
	blind bool

	mu    sync.Mutex
	conns []*wireConn
}

func newWireListener(t *testing.T) *wireListener {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { lis.Close() })
	return &wireListener{Listener: lis}
}

func (l *wireListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil || l.blind {
		return conn, err
	}
	c := &wireConn{Conn: conn, reader: bufio.NewReader(conn), dropPings: l.dropPings, streams: map[uint32]*wireStream{}}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.conns = append(l.conns, c)
	return c, nil
}

// accepted returns every connection so far, closed ones included.
func (l *wireListener) accepted() []*wireConn {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]*wireConn(nil), l.conns...)
}

// maxStreams is the most streams any one connection ever carried at once.
func (l *wireListener) maxStreams() int {
	most := 0
	for _, conn := range l.accepted() {
		_, highest := conn.counts()
		most = max(most, highest)
	}
	return most
}

// openStreams is how many streams are open on all connections.
func (l *wireListener) openStreams() int {
	total := 0
	for _, conn := range l.accepted() {
		open, _ := conn.counts()
		total += open
	}
	return total
}

// openConns is how many connections are open.
func (l *wireListener) openConns() int {
	total := 0
	for _, conn := range l.accepted() {
		if !conn.isClosed() {
			total++
		}
	}
	return total
}

type wireStream struct {
	clientEnded, serverEnded bool
}

type wireConn struct {
	net.Conn
	dropPings bool

	// Touched only by Read.
	reader  *bufio.Reader
	greeted bool
	ready   []byte // read from the client, not yet handed to the backend

	// Touched only by Write, whose calls don't overlap.
	written []byte // the start of a frame whose rest hasn't been written yet

	mu      sync.Mutex
	streams map[uint32]*wireStream
	highest int
	total   int
	largest int // DATA frame from the client
	closed  bool
}

func (c *wireConn) counts() (open, highest int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, c.highest
	}
	return len(c.streams), c.highest
}

// opened is how many streams the connection ever carried.
func (c *wireConn) opened() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total
}

// largestData is the largest DATA frame the client sent.
func (c *wireConn) largestData() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.largest
}

func (c *wireConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *wireConn) Close() error {
	c.markClosed()
	return c.Conn.Close()
}

func (c *wireConn) markClosed() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
}

func (c *wireConn) Read(p []byte) (int, error) {
	for len(c.ready) == 0 {
		if err := c.readMore(); err != nil {
			c.markClosed()
			return 0, err
		}
	}
	n := copy(p, c.ready)
	c.ready = c.ready[n:]
	return n, nil
}

func (c *wireConn) readMore() error {
	if !c.greeted {
		c.greeted = true
		c.ready = make([]byte, len(clientPreface))
		_, err := io.ReadFull(c.reader, c.ready)
		return err
	}
	header := make([]byte, 9)
	if _, err := io.ReadFull(c.reader, header); err != nil {
		return err
	}
	frame := append(header, make([]byte, frameLength(header))...)
	if _, err := io.ReadFull(c.reader, frame[9:]); err != nil {
		return err
	}
	c.note(frame, true)
	if c.dropPings && frame[3] == framePing {
		return nil
	}
	c.ready = frame
	return nil
}

func (c *wireConn) Write(p []byte) (int, error) {
	// Noted before they are written, so a stream the backend ends is counted
	// as ended before the client can know and open another.
	c.written = append(c.written, p...)
	for len(c.written) >= 9 && len(c.written) >= 9+frameLength(c.written) {
		n := 9 + frameLength(c.written)
		c.note(c.written[:n], false)
		c.written = c.written[n:]
	}
	return c.Conn.Write(p)
}

func frameLength(header []byte) int {
	return int(header[0])<<16 | int(header[1])<<8 | int(header[2])
}

func (c *wireConn) note(frame []byte, fromClient bool) {
	kind, flags := frame[3], frame[4]
	id := (uint32(frame[5])<<24 | uint32(frame[6])<<16 | uint32(frame[7])<<8 | uint32(frame[8])) & (1<<31 - 1)

	c.mu.Lock()
	defer c.mu.Unlock()
	switch kind {
	case frameReset:
		delete(c.streams, id)
	case frameHeaders, frameData:
		if fromClient && kind == frameData {
			c.largest = max(c.largest, frameLength(frame))
		}
		s := c.streams[id]
		if s == nil {
			if !fromClient || kind != frameHeaders {
				return
			}
			s = &wireStream{}
			c.streams[id] = s
			c.total++
			c.highest = max(c.highest, len(c.streams))
		}
		if flags&flagEndStream != 0 {
			if fromClient {
				s.clientEnded = true
			} else {
				s.serverEnded = true
			}
		}
		if s.clientEnded && s.serverEnded {
			delete(c.streams, id)
		}
	}
}
