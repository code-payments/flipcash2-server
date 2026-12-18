package edge

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// frame returns an HTTP/2 frame on stream 0.
func frame(kind, flags byte, payload ...byte) []byte {
	n := len(payload)
	return append([]byte{byte(n >> 16), byte(n >> 8), byte(n), kind, flags, 0, 0, 0, 0}, payload...)
}

type readerConn struct {
	net.Conn
	io.Reader
}

func (c readerConn) Read(p []byte) (int, error) { return c.Reader.Read(p) }

func TestSettingsConn_LowersTheFrameSize(t *testing.T) {
	streams := []byte{0, 3, 0, 0, 0, 5} // 5 streams at a time: not the one to change
	large, lowered := []byte{0, 5, 0xff, 0xff, 0xff, 0xff}, []byte{0, 5, 0, 0, 0x40, 0}
	ping := frame(framePing, 0, 0, 5, 1, 2, 3, 4, 5, 6)
	data := frame(frameData, 0, bytes.Repeat([]byte{0, 5, 9, 9, 9, 9}, 50)...)

	stream := func(size []byte) []byte {
		return slices.Concat(
			frame(settingsFrame, 0, slices.Concat(streams, size, streams)...),
			frame(settingsFrame, settingsAck),
			ping,
			data,
			frame(settingsFrame, 0), // nothing in it
			frame(settingsFrame, 0, slices.Concat(size, streams, size)...), // raised again later
			ping,
		)
	}
	for size := 1; size <= 64; size++ { // of each read, so that they end anywhere
		conn := &settingsConn{Conn: readerConn{Reader: bytes.NewReader(stream(large))}, received: make(chan struct{})}
		var got []byte
		buf := make([]byte, size)
		for {
			n, err := conn.Read(buf)
			got = append(got, buf[:n]...)
			if err != nil {
				break
			}
		}
		require.Equal(t, stream(lowered), got, size)
		require.Equal(t, 7, conn.frames)
	}
}

func TestSettingsConn_SaysWhenTheFirstFrameIsDealtWith(t *testing.T) {
	first := frame(settingsFrame, 0, 0, 3, 0, 0, 0, 5)
	conn := &settingsConn{Conn: readerConn{Reader: bytes.NewReader(append(first, frame(settingsFrame, settingsAck)...))}, received: make(chan struct{})}
	buf := make([]byte, 1)
	for range first {
		conn.Read(buf)
		select {
		case <-conn.received:
			t.Fatal("too early")
		default:
		}
	}
	conn.Read(buf)
	<-conn.received
}

// Go's client sizes the buffer each call holds by the same setting that says
// how large a frame it may send, so the frames show the size of the buffer.
func TestPool_EndpointCantRaiseTheFrameSize(t *testing.T) {
	lis := newWireListener(t)
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{
		Protocols: protocols,
		HTTP2:     &http.HTTP2Config{MaxReadFrameSize: 16<<20 - 1},
		Handler:   http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { io.Copy(io.Discard, r.Body) }),
	}
	go server.Serve(lis)
	t.Cleanup(func() { server.Close() })

	p := newTestPool(t, lis.Addr().String(), 4)
	resp, err := poolRequestWith(t.Context(), p, "/", io.NopCloser(bytes.NewReader(make([]byte, 4<<20))))
	require.NoError(t, err)
	resp.Body.Close()
	require.Eventually(t, func() bool { return lis.openStreams() == 0 }, waitFor, time.Millisecond)
	require.Equal(t, maxSentFrameSize, lis.accepted()[0].largestData())
}
