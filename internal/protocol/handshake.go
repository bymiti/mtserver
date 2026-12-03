package protocol

import (
	"crypto/rand"
	"errors"
	"math"
	"slices"

	"github.com/goforgames/gopherserver/pkg/wire"
)

// Version is the protocol version this package speaks.
const Version uint64 = 1

// SupportedVersions lists the protocol versions this package speaks.
var SupportedVersions = []uint64{Version}

// Handshake limits.
const (
	MaxOfferedVersions = 16  // most versions a client may offer
	MaxClientLen       = 255 // longest client description, in bytes
	MaxSessionLen      = 64  // longest session ID, in bytes
	MinTokenLen        = 16  // shortest resume token, in bytes
	MaxTokenLen        = 64  // longest resume token, in bytes
	TokenLen           = 32  // length of tokens made by NewResumeToken
)

// ErrNoCommonVersion reports that client and server share no version.
var ErrNoCommonVersion = errors.New("protocol: no common version")

// Negotiate returns the highest version in both offered and supported.
func Negotiate(offered, supported []uint64) (uint64, error) {
	best := uint64(0)
	for _, v := range offered {
		if v > best && slices.Contains(supported, v) {
			best = v
		}
	}
	if best == 0 {
		return 0, ErrNoCommonVersion
	}
	return best, nil
}

// NewResumeToken returns a fresh random resume token of TokenLen bytes.
func NewResumeToken() []byte {
	t := make([]byte, TokenLen)
	_, _ = rand.Read(t) // crypto/rand.Read never fails; it crashes instead.
	return t
}

func versionsValue(vs []uint64) []any {
	out := make([]any, len(vs))
	for i, v := range vs {
		out[i] = v
	}
	return out
}

func control(k Kind, body map[string]any) Message {
	return Message{Kind: k, Body: body}
}

// checked returns m if parse accepts it, so building a message applies the
// same body rules as receiving one.
func checked[T any](m Message, parse func(Message) (T, error)) (Message, error) {
	if _, err := parse(m); err != nil {
		return Message{}, err
	}
	return m, nil
}

// Hello opens a new session. It is the first message a client sends.
type Hello struct {
	Versions []uint64 // protocol versions the client speaks
	MaxFrame uint64   // largest frame the client accepts
	Client   string   // optional free-form client name and version
}

// Message returns h as a hello message. It fails when h breaks the body
// rules a receiver checks, so a sender never builds a hello its peer rejects.
func (h Hello) Message() (Message, error) {
	body := map[string]any{"versions": versionsValue(h.Versions), "max_frame": h.MaxFrame}
	if h.Client != "" {
		body["client"] = h.Client
	}
	return checked(control(KindHello, body), ParseHello)
}

// ParseHello reads a hello message.
func ParseHello(m Message) (Hello, error) {
	f := bodyFields(m, KindHello)
	h := Hello{
		Versions: f.versions("versions"),
		MaxFrame: f.uintIn("max_frame", true, wire.MinFrameLimit, wire.MaxFrameLimit),
		Client:   f.str("client", false, MaxClientLen),
	}
	return h, f.err
}

// Welcome accepts a hello and starts a new session.
type Welcome struct {
	Version        uint64 // the negotiated protocol version
	Session        string // session ID
	Token          []byte // resume token for the next Resume
	MaxFrame       uint64 // largest frame the server accepts
	HeartbeatMS    uint64 // longest gap between client pings, in milliseconds
	ResumeWindowMS uint64 // how long the server keeps a dropped session, in milliseconds
}

func (w Welcome) body() map[string]any {
	return map[string]any{
		"version":          w.Version,
		"session":          w.Session,
		"token":            w.Token,
		"max_frame":        w.MaxFrame,
		"heartbeat_ms":     w.HeartbeatMS,
		"resume_window_ms": w.ResumeWindowMS,
	}
}

// Message returns w as a welcome message. It fails when w breaks the body
// rules, as Hello.Message does.
func (w Welcome) Message() (Message, error) {
	return checked(control(KindWelcome, w.body()), ParseWelcome)
}

func parseWelcome(f *fields) Welcome {
	w := Welcome{
		Version:        f.uintIn("version", true, 1, math.MaxUint64),
		Session:        f.str("session", true, MaxSessionLen),
		Token:          f.bytes("token", true, MinTokenLen, MaxTokenLen),
		MaxFrame:       f.uintIn("max_frame", true, wire.MinFrameLimit, wire.MaxFrameLimit),
		HeartbeatMS:    f.uintIn("heartbeat_ms", true, 1, math.MaxUint64),
		ResumeWindowMS: f.uint("resume_window_ms", true),
	}
	return w
}

// ParseWelcome reads a welcome message.
func ParseWelcome(m Message) (Welcome, error) {
	f := bodyFields(m, KindWelcome)
	w := parseWelcome(f)
	return w, f.err
}

// Resume continues a session after a dropped connection. A client sends it
// in place of Hello.
type Resume struct {
	Versions     []uint64 // protocol versions the client speaks
	MaxFrame     uint64   // largest frame the client accepts
	Session      string   // the session to resume
	Token        []byte   // the latest token the server gave for it
	LastReceived uint64   // ID of the last session message the client received
}

// Message returns r as a resume message. It fails when r breaks the body
// rules, as Hello.Message does.
func (r Resume) Message() (Message, error) {
	return checked(control(KindResume, map[string]any{
		"versions":      versionsValue(r.Versions),
		"max_frame":     r.MaxFrame,
		"session":       r.Session,
		"token":         r.Token,
		"last_received": r.LastReceived,
	}), ParseResume)
}

// ParseResume reads a resume message.
func ParseResume(m Message) (Resume, error) {
	f := bodyFields(m, KindResume)
	r := Resume{
		Versions:     f.versions("versions"),
		MaxFrame:     f.uintIn("max_frame", true, wire.MinFrameLimit, wire.MaxFrameLimit),
		Session:      f.str("session", true, MaxSessionLen),
		Token:        f.bytes("token", true, MinTokenLen, MaxTokenLen),
		LastReceived: f.uint("last_received", true),
	}
	return r, f.err
}

// Resumed accepts a resume. It carries the same fields as Welcome, with a
// new token, plus the server's side of the acknowledgement.
type Resumed struct {
	Welcome
	LastReceived uint64 // ID of the last session message the server received
}

// Message returns r as a resumed message. It fails when r breaks the body
// rules, as Hello.Message does.
func (r Resumed) Message() (Message, error) {
	body := r.body()
	body["last_received"] = r.LastReceived
	return checked(control(KindResumed, body), ParseResumed)
}

// ParseResumed reads a resumed message.
func ParseResumed(m Message) (Resumed, error) {
	f := bodyFields(m, KindResumed)
	r := Resumed{Welcome: parseWelcome(f), LastReceived: f.uint("last_received", true)}
	return r, f.err
}

// Heartbeat is the body of a ping or pong. It acknowledges received session
// messages, so the peer can drop them from its resume buffer.
type Heartbeat struct {
	LastReceived uint64 // ID of the last session message received
}

// Ping returns h as a ping message.
func (h Heartbeat) Ping() Message {
	return control(KindPing, map[string]any{"last_received": h.LastReceived})
}

// Pong returns h as a pong message.
func (h Heartbeat) Pong() Message {
	return control(KindPong, map[string]any{"last_received": h.LastReceived})
}

// ParseHeartbeat reads a ping or pong message.
func ParseHeartbeat(m Message) (Heartbeat, error) {
	f := bodyFields(m, KindPing, KindPong)
	h := Heartbeat{LastReceived: f.uint("last_received", true)}
	return h, f.err
}

// Bye ends a connection on purpose.
type Bye struct {
	Reason string // short machine-readable reason, such as "shutdown"
	// Resume tells the client to reconnect and resume its session, as during
	// a server update. When false the session has ended and its token is void.
	Resume bool
}

// Message returns b as a bye message. It leaves out an empty reason and
// fails when the reason is too long.
func (b Bye) Message() (Message, error) {
	body := map[string]any{"resume": b.Resume}
	if b.Reason != "" {
		body["reason"] = b.Reason
	}
	return checked(control(KindBye, body), ParseBye)
}

// ParseBye reads a bye message.
func ParseBye(m Message) (Bye, error) {
	f := bodyFields(m, KindBye)
	b := Bye{Reason: f.str("reason", false, MaxNameLen), Resume: f.boolean("resume")}
	return b, f.err
}
