package storeapi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/transport"
)

// Client calls the store API over one Unix socket connection. Calls are
// made one at a time; concurrent callers wait their turn.
type Client struct {
	mu     sync.Mutex
	conn   transport.Conn
	nextID uint64
}

// Dial connects to the store API at the Unix socket path.
func Dial(ctx context.Context, path string) (*Client, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("storeapi: %w", err)
	}
	return &Client{conn: transport.NewStream(c)}, nil
}

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }

// Call sends request name with body and returns the reply body. A call the
// server answers with an error returns that error as a protocol.ErrorBody.
func (c *Client) Call(ctx context.Context, name string, body any) (any, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	req := protocol.Message{Kind: protocol.KindRequest, ID: c.nextID, Name: name, Body: body}
	out, err := req.Marshal()
	if err != nil {
		return nil, err
	}
	if err := c.conn.Write(ctx, out); err != nil {
		return nil, err
	}
	payload, err := c.conn.Read(ctx)
	if err != nil {
		return nil, err
	}
	m, err := protocol.Unmarshal(payload)
	if err != nil {
		return nil, err
	}
	switch {
	case m.Kind == protocol.KindReply && m.ReplyTo == req.ID:
		return m.Body, nil
	case m.Kind == protocol.KindError:
		e, err := protocol.ParseError(m)
		if err != nil {
			return nil, err
		}
		return nil, e
	}
	return nil, errors.New("storeapi: unexpected answer")
}
