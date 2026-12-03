package protocol

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/goforgames/gopherserver/pkg/wire"
)

// Kind is the type of a message.
type Kind byte

// Message kinds. Control kinds manage the connection; session kinds carry
// game and server traffic and are numbered for resume.
const (
	KindHello   Kind = 1  // client opens a new session
	KindWelcome Kind = 2  // server accepts a new session
	KindResume  Kind = 3  // client resumes an existing session
	KindResumed Kind = 4  // server accepts a resume
	KindRequest Kind = 5  // expects a Reply or an Error
	KindReply   Kind = 6  // answers a Request
	KindMessage Kind = 7  // one-way message, no answer
	KindError   Kind = 8  // reports a failure
	KindPing    Kind = 9  // heartbeat and acknowledgement
	KindPong    Kind = 10 // answers a Ping
	KindBye     Kind = 11 // ends the connection
)

var kindNames = map[Kind]string{
	KindHello: "hello", KindWelcome: "welcome", KindResume: "resume",
	KindResumed: "resumed", KindRequest: "request", KindReply: "reply",
	KindMessage: "message", KindError: "error", KindPing: "ping",
	KindPong: "pong", KindBye: "bye",
}

func (k Kind) String() string {
	if s, ok := kindNames[k]; ok {
		return s
	}
	return fmt.Sprintf("kind(%d)", byte(k))
}

// Valid reports whether k is a defined kind.
func (k Kind) Valid() bool {
	_, ok := kindNames[k]
	return ok
}

// Control reports whether k is a control kind. Control messages carry no
// ID, reply ID, target or name, and are never replayed on resume.
func (k Kind) Control() bool {
	switch k {
	case KindHello, KindWelcome, KindResume, KindResumed, KindPing, KindPong, KindBye:
		return true
	}
	return false
}

// TargetType says what a message's target ID names.
type TargetType byte

// Target types.
const (
	TargetNone TargetType = 0 // the server itself
	TargetRoom TargetType = 1 // a room, by room ID
	TargetGame TargetType = 2 // a game, by game ID
)

// Target addresses a room or game by ID. For a message from a client it is
// the destination; for a message to a client it is the source. Room and game
// IDs start at 1; ID 0 names no room or game.
type Target struct {
	Type TargetType
	ID   uint64
}

// MaxNameLen is the longest message name, in bytes.
const MaxNameLen = 255

// Message is one protocol message: the envelope fields and a body value.
type Message struct {
	Kind Kind
	// ID numbers session messages from 1, increasing by one per message on
	// each side of a session. It is 0 for control messages and for an Error
	// that belongs to the connection rather than the session. An Error with
	// an ID is part of the session and is replayed on resume; one that
	// answers a request always has an ID.
	ID uint64
	// ReplyTo is the ID of the Request that a Reply or Error answers.
	ReplyTo uint64
	Target  Target
	// Name says what a Request or Message is, such as "join" or "move".
	Name string
	// Body holds any value the wire encoding supports; nil when empty.
	Body any
}

// ErrInvalidMessage reports a message whose fields break the envelope rules.
var ErrInvalidMessage = errors.New("protocol: invalid message")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidMessage, fmt.Sprintf(format, args...))
}

// Validate checks m against the envelope rules in docs/protocol.md.
func (m *Message) Validate() error {
	if !m.Kind.Valid() {
		return invalid("unknown kind %d", byte(m.Kind))
	}
	switch m.Target.Type {
	case TargetNone:
		if m.Target.ID != 0 {
			return invalid("target ID without a target type")
		}
	case TargetRoom, TargetGame:
		if m.Target.ID == 0 {
			return invalid("a room or game target needs an ID of at least 1")
		}
	default:
		return invalid("unknown target type %d", byte(m.Target.Type))
	}
	if len(m.Name) > MaxNameLen {
		return invalid("name is %d bytes, limit %d", len(m.Name), MaxNameLen)
	}
	if !utf8.ValidString(m.Name) {
		return invalid("name is not valid UTF-8")
	}
	if m.Kind.Control() {
		if m.ID != 0 || m.ReplyTo != 0 || m.Target.Type != TargetNone || m.Name != "" {
			return invalid("%s carries only a body", m.Kind)
		}
		return nil
	}
	switch m.Kind {
	case KindRequest, KindMessage:
		if m.ID == 0 || m.ReplyTo != 0 || m.Name == "" {
			return invalid("%s needs an ID and a name and no reply ID", m.Kind)
		}
	case KindReply:
		if m.ID == 0 || m.ReplyTo == 0 || m.Name != "" {
			return invalid("reply needs an ID and a reply ID and no name")
		}
	case KindError:
		if m.Name != "" {
			return invalid("error has no name")
		}
		if m.ReplyTo != 0 && m.ID == 0 {
			return invalid("an error that answers a request needs an ID")
		}
	}
	return nil
}

// Marshal validates m and returns its encoding, ready to be a frame payload.
func (m *Message) Marshal() ([]byte, error) {
	return m.AppendTo(nil)
}

// AppendTo validates m and appends its encoding to dst.
func (m *Message) AppendTo(dst []byte) ([]byte, error) {
	if err := m.Validate(); err != nil {
		return dst, err
	}
	dst = append(dst, byte(m.Kind))
	dst = wire.AppendUvarint(dst, m.ID)
	dst = wire.AppendUvarint(dst, m.ReplyTo)
	dst = append(dst, byte(m.Target.Type))
	if m.Target.Type != TargetNone {
		dst = wire.AppendUvarint(dst, m.Target.ID)
	}
	dst = wire.AppendUvarint(dst, uint64(len(m.Name)))
	dst = append(dst, m.Name...)
	return wire.AppendValue(dst, m.Body)
}

// Unmarshal decodes and validates one message from a frame payload. Decode
// failures wrap wire.ErrMalformed; rule violations wrap ErrInvalidMessage.
func Unmarshal(b []byte) (Message, error) {
	if len(b) == 0 {
		return Message{}, fmt.Errorf("%w: empty message", wire.ErrMalformed)
	}
	m := Message{Kind: Kind(b[0])}
	r := reader{b: b, off: 1}
	m.ID = r.uvarint()
	m.ReplyTo = r.uvarint()
	m.Target.Type = TargetType(r.byte())
	if m.Target.Type != TargetNone {
		m.Target.ID = r.uvarint()
	}
	m.Name = r.name()
	if r.err != nil {
		return Message{}, r.err
	}
	var err error
	if m.Body, err = wire.Unmarshal(b[r.off:]); err != nil {
		return Message{}, err
	}
	if err := m.Validate(); err != nil {
		return Message{}, err
	}
	return m, nil
}

// reader decodes envelope fields in order and keeps the first error.
type reader struct {
	b   []byte
	off int
	err error
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n, err := wire.ReadUvarint(r.b[r.off:])
	r.off += n
	r.err = err
	return v
}

func (r *reader) byte() byte {
	if r.err != nil {
		return 0
	}
	if r.off >= len(r.b) {
		r.err = fmt.Errorf("%w: truncated envelope", wire.ErrMalformed)
		return 0
	}
	c := r.b[r.off]
	r.off++
	return c
}

func (r *reader) name() string {
	n := r.uvarint()
	if r.err != nil {
		return ""
	}
	if n > MaxNameLen || n > uint64(len(r.b)-r.off) {
		r.err = fmt.Errorf("%w: bad name length %d", wire.ErrMalformed, n)
		return ""
	}
	s := string(r.b[r.off : r.off+int(n)])
	r.off += int(n)
	return s
}
