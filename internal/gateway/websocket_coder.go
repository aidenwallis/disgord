package gateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/aidenwallis/disgord/json"

	"go.uber.org/atomic"

	"github.com/coder/websocket"
)

var errConnNotOpen = errors.New("websocket connection is not open")
var errCloseTimedOut = errors.New("websocket close handshake timed out, connection force-closed")

// newConn creates the long-lived wrapper used by the (legacy) voice client.
func newConn(httpClient *http.Client) (Conn, error) {
	return &wsConn{
		httpClient: httpClient,
	}, nil
}

// newSessionConn creates the wrapper for one event client session. Every write is bounded by writeTimeout and the
// close handshake is bounded by closeTimeout.
func newSessionConn(httpClient *http.Client, writeTimeout, closeTimeout time.Duration) sessionConn {
	return &wsConn{
		httpClient:   httpClient,
		writeTimeout: writeTimeout,
		closeTimeout: closeTimeout,
	}
}

// wsConn wraps a github.com/coder/websocket connection.
type wsConn struct {
	mu           sync.RWMutex
	c            *websocket.Conn
	raw          io.Closer // the upgraded connection underneath c, used to force-close a stalled close handshake
	httpClient   *http.Client
	writeTimeout time.Duration
	closeTimeout time.Duration // 0: unbounded (legacy voice behaviour)
	isConnected  atomic.Bool
}

func (g *wsConn) conn() (*websocket.Conn, io.Closer) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.c, g.raw
}

func (g *wsConn) Open(ctx context.Context, endpoint string, requestHeader http.Header) (err error) {
	httpClient, raw := captureUpgradedConn(g.httpClient)

	// establish ws connection
	c, _, err := websocket.Dial(ctx, endpoint, &websocket.DialOptions{
		HTTPClient: httpClient,
		HTTPHeader: requestHeader,
	})
	if err != nil {
		if c != nil {
			_ = c.CloseNow()
		}
		return err
	}

	c.SetReadLimit(32768 * 10000) // discord.. Can we add stream support?
	g.mu.Lock()
	g.c = c
	g.raw = raw.get()
	g.mu.Unlock()
	g.isConnected.Store(true)
	return nil
}

// upgradedConn records the connection body of the 101 Switching Protocols response.
type upgradedConn struct {
	mu  sync.Mutex
	rwc io.Closer
}

func (u *upgradedConn) get() io.Closer {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.rwc
}

// captureTransport hands every response through unchanged and remembers the upgraded connection.
type captureTransport struct {
	next http.RoundTripper
	conn *upgradedConn
}

func (t *captureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err == nil && resp.StatusCode == http.StatusSwitchingProtocols {
		if rwc, ok := resp.Body.(io.ReadWriteCloser); ok {
			t.conn.mu.Lock()
			t.conn.rwc = rwc
			t.conn.mu.Unlock()
		}
	}
	return resp, err
}

// captureUpgradedConn returns a copy of httpClient whose transport records the upgraded connection, so that the
// close handshake can be aborted by closing it directly: coder/websocket offers no way to force-close a connection
// while its own Close is still running.
func captureUpgradedConn(httpClient *http.Client) (*http.Client, *upgradedConn) {
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	next := httpClient.Transport
	if next == nil {
		next = http.DefaultTransport
	}
	raw := &upgradedConn{}
	client := *httpClient
	client.Transport = &captureTransport{next: next, conn: raw}
	return &client, raw
}

func (g *wsConn) WriteJSON(v interface{}) (err error) {
	c, _ := g.conn()
	if c == nil {
		return errConnNotOpen
	}

	data, err := json.Marshal(v)
	if err != nil {
		return err
	}

	ctx := context.Background()
	if g.writeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, g.writeTimeout)
		defer cancel()
	}
	return c.Write(ctx, websocket.MessageText, data)
}

func (g *wsConn) Close() (err error) {
	return g.closeWith(websocket.StatusNormalClosure, "Bot is shutting down")
}

// CloseWithStatus performs the close handshake, bounded by closeTimeout.
//
// Known limitation: if Close takes the read lock before our receiver does, it consumes the peer's close frame
// itself and the peer's close code is lost to the receiver. A fatal code sent at that moment can therefore be
// lost: the shard keeps retrying with the normal backoff until a fatal code reaches the receiver, which then
// stops it.
func (g *wsConn) CloseWithStatus(code int, reason string) error {
	return g.closeWith(websocket.StatusCode(code), reason)
}

func (g *wsConn) closeWith(code websocket.StatusCode, reason string) (err error) {
	c, raw := g.conn()
	if c == nil {
		g.isConnected.Store(false)
		return nil
	}

	if g.closeTimeout <= 0 {
		err = c.Close(code, reason)
	} else {
		err = closeBounded(c, raw, code, reason, g.closeTimeout)
	}
	if !g.isConnected.Load() {
		err = nil // discard error if we're already closed, should be a noop anyways
	}
	g.isConnected.Store(false)
	return err
}

// closeBounded runs the close handshake with an absolute deadline. coder/websocket bounds the handshake by 5s+5s,
// except when it discards the payload of a partially received frame: that read has no deadline and a stalled
// peer blocks it forever.
func closeBounded(c *websocket.Conn, raw io.Closer, code websocket.StatusCode, reason string, timeout time.Duration) error {
	done := make(chan error, 1)
	go func() {
		done <- c.Close(code, reason)
	}()

	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case err := <-done:
		return err
	case <-t.C:
	}

	// Closing the upgraded connection underneath fails the stalled read, which lets Close finish.
	if raw != nil {
		_ = raw.Close()
	} else {
		_ = c.CloseNow()
	}

	grace := time.NewTimer(time.Second)
	defer grace.Stop()
	select {
	case <-done:
	case <-grace.C:
	}
	return errCloseTimedOut
}

func (g *wsConn) Read(ctx context.Context) (packet []byte, err error) {
	c, _ := g.conn()
	if c == nil {
		return nil, errConnNotOpen
	}

	var messageType websocket.MessageType
	messageType, packet, err = c.Read(ctx)
	if err != nil {
		// Cancelling Read by ctx results in closed WS
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			g.isConnected.Store(false)
			return nil, context.Canceled
		}
		var closeErr websocket.CloseError
		if errors.As(err, &closeErr) {
			g.isConnected.Store(false)
			err = &CloseErr{
				code: int(closeErr.Code),
				info: closeErr.Error(),
			}
		}
		return nil, err
	}

	if messageType == websocket.MessageBinary {
		packet, err = decompressBytes(packet)
	}
	return packet, nil
}

func (g *wsConn) Disconnected() bool {
	return !g.isConnected.Load()
}

var _ Conn = (*wsConn)(nil)
var _ sessionConn = (*wsConn)(nil)
