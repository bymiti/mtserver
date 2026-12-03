package testclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/goforgames/gopherserver/internal/protocol"
)

// UDP is a session's datagram binding seen from the client. One goroutine
// may send while another receives.
type UDP struct {
	conn    *net.UDPConn
	binding protocol.UDPBinding

	sent   uint64                // sequence number of the last datagram sent
	window protocol.ReplayWindow // sequence numbers taken from the server
}

// BindUDP asks the server for a datagram binding over the connection and
// opens a UDP socket to host, at the port the binding names.
func (c *Client) BindUDP(ctx context.Context, host string) (*UDP, error) {
	m, err := c.Call(ctx, protocol.Target{}, protocol.UDPBind, nil)
	if err != nil {
		return nil, err
	}
	if m.Kind == protocol.KindError {
		body, err := protocol.ParseError(m)
		if err != nil {
			return nil, err
		}
		return nil, &ServerError{body}
	}
	b, err := protocol.ParseUDPBinding(m.Body)
	if err != nil {
		return nil, err
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "udp", net.JoinHostPort(host, strconv.Itoa(int(b.Port))))
	if err != nil {
		return nil, err
	}
	return &UDP{conn: conn.(*net.UDPConn), binding: b}, nil
}

// Binding returns the binding the server gave.
func (u *UDP) Binding() protocol.UDPBinding { return u.binding }

// Send sends a one-way message to target in the next datagram.
func (u *UDP) Send(target protocol.Target, name string, body any) error {
	return u.SendMessage(protocol.Message{Kind: protocol.KindMessage, Target: target, Name: name, Body: body})
}

// SendMessage numbers m as the next datagram and sends it.
func (u *UDP) SendMessage(m protocol.Message) error {
	u.sent++
	m.ID = u.sent
	d, err := protocol.SealDatagram(protocol.DatagramToServer, u.binding.ID, &u.binding.Key, m)
	if err != nil {
		return err
	}
	return u.SendRaw(d)
}

// SendRaw sends b as it is.
func (u *UDP) SendRaw(b []byte) error {
	_, err := u.conn.Write(b)
	return err
}

// Receive returns the message in the next authentic, fresh datagram from
// the server, skipping any other, until ctx ends.
func (u *UDP) Receive(ctx context.Context) (protocol.Message, error) {
	d, ok := ctx.Deadline()
	if !ok {
		d = time.Time{}
	}
	_ = u.conn.SetReadDeadline(d)
	stop := context.AfterFunc(ctx, func() { _ = u.conn.SetReadDeadline(time.Unix(1, 0)) })
	defer stop()
	buf := make([]byte, protocol.MaxDatagram+1)
	for {
		n, err := u.conn.Read(buf)
		if err != nil {
			if ctx.Err() != nil {
				return protocol.Message{}, ctx.Err()
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				return protocol.Message{}, fmt.Errorf("testclient: udp receive: %w", context.DeadlineExceeded)
			}
			return protocol.Message{}, err
		}
		m, err := protocol.OpenDatagram(buf[:n], protocol.DatagramToClient, &u.binding.Key)
		if err != nil || !u.window.Accept(m.ID) {
			continue
		}
		return m, nil
	}
}

// Ping sends udp.ping until the server answers with udp.pong, which
// tells it the client's address, or until ctx ends. Other datagrams
// that arrive meanwhile are dropped.
func (u *UDP) Ping(ctx context.Context) error {
	for {
		if err := u.Send(protocol.Target{}, protocol.UDPPing, nil); err != nil {
			return err
		}
		wait, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		for {
			m, err := u.Receive(wait)
			if err != nil {
				break
			}
			if m.Name == protocol.UDPPong && m.Target.Type == protocol.TargetNone {
				cancel()
				return nil
			}
		}
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// Close closes the UDP socket.
func (u *UDP) Close() error { return u.conn.Close() }
