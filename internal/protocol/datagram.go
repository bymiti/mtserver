package protocol

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
)

// Datagrams carry one-way messages over UDP beside a session's
// connection; docs/protocol.md, "Datagrams", defines them. A datagram is
//
//	direction:1 | binding:uint64 | message | tag:16
//
// where the message is a one-way message whose ID is the datagram's
// sequence number, and the tag is HMAC-SHA256 with the binding's key over
// everything before it, cut to 16 bytes.
const (
	// DatagramToServer and DatagramToClient are the direction bytes.
	DatagramToServer byte = 1
	DatagramToClient byte = 2
	// MaxDatagram is the largest datagram, header and tag included, so
	// that one fits a typical path MTU without IP fragmentation.
	MaxDatagram = 1200
	// DatagramKeySize is the size of a binding's key.
	DatagramKeySize = 32

	datagramHeader = 9
	datagramTag    = 16
)

// DatagramKey authenticates the datagrams of one binding.
type DatagramKey [DatagramKeySize]byte

// Datagram errors.
var (
	// ErrBadDatagram reports a datagram that is malformed, fails its tag
	// or comes from the wrong direction.
	ErrBadDatagram = errors.New("protocol: bad datagram")
	// ErrDatagramTooLarge reports a message that does not fit a datagram.
	ErrDatagramTooLarge = errors.New("protocol: message too large for a datagram")
)

// SealDatagram encodes m, a one-way message numbered with the datagram's
// sequence number, as a datagram of binding in direction dir.
func SealDatagram(dir byte, binding uint64, key *DatagramKey, m Message) ([]byte, error) {
	if m.Kind != KindMessage {
		return nil, fmt.Errorf("%w: a datagram carries a message, not a %s", ErrInvalidMessage, m.Kind)
	}
	b := make([]byte, datagramHeader, 64)
	b[0] = dir
	binary.BigEndian.PutUint64(b[1:], binding)
	b, err := m.AppendTo(b)
	if err != nil {
		return nil, err
	}
	if len(b)+datagramTag > MaxDatagram {
		return nil, fmt.Errorf("%w: %d bytes", ErrDatagramTooLarge, len(b)+datagramTag)
	}
	return append(b, datagramMAC(key, b)...), nil
}

// DatagramBinding returns the binding ID a datagram names, unchecked, so
// the receiver can find the binding's key.
func DatagramBinding(b []byte) (uint64, bool) {
	if len(b) < datagramHeader+datagramTag {
		return 0, false
	}
	return binary.BigEndian.Uint64(b[1:]), true
}

// OpenDatagram checks a datagram's direction and tag against key and
// returns its message.
func OpenDatagram(b []byte, dir byte, key *DatagramKey) (Message, error) {
	if len(b) < datagramHeader+datagramTag || len(b) > MaxDatagram || b[0] != dir {
		return Message{}, ErrBadDatagram
	}
	body, tag := b[:len(b)-datagramTag], b[len(b)-datagramTag:]
	if !hmac.Equal(tag, datagramMAC(key, body)) {
		return Message{}, ErrBadDatagram
	}
	m, err := Unmarshal(body[datagramHeader:])
	if err != nil {
		return Message{}, fmt.Errorf("%w: %w", ErrBadDatagram, err)
	}
	if m.Kind != KindMessage {
		return Message{}, fmt.Errorf("%w: carries a %s", ErrBadDatagram, m.Kind)
	}
	return m, nil
}

func datagramMAC(key *DatagramKey, b []byte) []byte {
	h := hmac.New(sha256.New, key[:])
	h.Write(b)
	return h.Sum(nil)[:datagramTag]
}

// replayWindowSize is how far behind the highest sequence number a
// datagram may arrive and still be taken.
const replayWindowSize = 64

// ReplayWindow takes each datagram sequence number at most once: numbers
// above the highest seen, and unseen ones up to 63 behind it. Older
// numbers and 0 are refused. The zero value is ready to use.
type ReplayWindow struct {
	top  uint64 // highest number taken
	seen uint64 // bit i: top-i was taken
}

// Accept reports whether seq is new, and records it.
func (w *ReplayWindow) Accept(seq uint64) bool {
	if seq == 0 {
		return false
	}
	if seq > w.top {
		if shift := seq - w.top; shift >= replayWindowSize {
			w.seen = 0
		} else {
			w.seen <<= shift
		}
		w.seen |= 1
		w.top = seq
		return true
	}
	d := w.top - seq
	if d >= replayWindowSize || w.seen&(1<<d) != 0 {
		return false
	}
	w.seen |= 1 << d
	return true
}

// Names of the messages that set up datagrams. The client sends UDPBind
// as a request with no target on its connection. The others are datagrams
// with no target: UDPPing and UDPConfirm from the client, and UDPPong and
// UDPChallenge from the server. The body of UDPChallenge is
// UDPChallengeSize random bytes, which UDPConfirm returns from the address
// they were sent to.
const (
	UDPBind      = "udp.bind"
	UDPPing      = "udp.ping"
	UDPPong      = "udp.pong"
	UDPChallenge = "udp.challenge"
	UDPConfirm   = "udp.confirm"
)

// UDPChallengeSize is the size of a UDPChallenge body.
const UDPChallengeSize = 8

// UDPBinding is the reply to UDPBind: what a client needs to send and
// read datagrams for its session.
type UDPBinding struct {
	ID   uint64      // binding ID, carried in every datagram
	Key  DatagramKey // authenticates the binding's datagrams
	Port uint16      // the port the server listens on for datagrams
}

// Body returns b as a reply body.
func (b UDPBinding) Body() map[string]any {
	return map[string]any{"binding": b.ID, "key": b.Key[:], "port": uint64(b.Port)}
}

// ParseUDPBinding reads the reply to UDPBind.
func ParseUDPBinding(body any) (UDPBinding, error) {
	m, ok := body.(map[string]any)
	if !ok {
		return UDPBinding{}, fmt.Errorf("%w: %s reply is %T, not a map", ErrInvalidMessage, UDPBind, body)
	}
	id, ok1 := m["binding"].(uint64)
	key, ok2 := m["key"].([]byte)
	port, ok3 := m["port"].(uint64)
	if !ok1 || !ok2 || !ok3 || id == 0 || len(key) != DatagramKeySize || port == 0 || port > 65535 {
		return UDPBinding{}, fmt.Errorf("%w: bad %s reply", ErrInvalidMessage, UDPBind)
	}
	b := UDPBinding{ID: id, Port: uint16(port)}
	copy(b.Key[:], key)
	return b, nil
}
