package protocol

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/goforgames/gopherserver/pkg/wire"
)

// wireTrip sends m through the encoding, as a peer would receive it.
func wireTrip(t *testing.T, m Message) Message {
	t.Helper()
	b, err := m.Marshal()
	if err != nil {
		t.Fatalf("Marshal(%v): %v", m.Kind, err)
	}
	got, err := Unmarshal(b)
	if err != nil {
		t.Fatalf("Unmarshal(%v): %v", m.Kind, err)
	}
	return got
}

// must unwraps a message built from known-good fields.
func must(m Message, err error) Message {
	if err != nil {
		panic(err)
	}
	return m
}

func checkTrip[T any](t *testing.T, want T, m Message, parse func(Message) (T, error)) {
	t.Helper()
	got, err := parse(wireTrip(t, m))
	if err != nil {
		t.Fatalf("parse %v: %v", m.Kind, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%v round trip:\n got %#v\nwant %#v", m.Kind, got, want)
	}
}

func TestHandshakeRoundTrip(t *testing.T) {
	token := NewResumeToken()
	welcome := Welcome{
		Version: 1, Session: "s-123", Token: token, MaxFrame: wire.DefaultMaxFrame,
		HeartbeatMS: 15000, ResumeWindowMS: 60000,
	}
	hello := Hello{Versions: []uint64{1, 2}, MaxFrame: 65536, Client: "test-client/1.0"}
	checkTrip(t, hello, must(hello.Message()), ParseHello)
	bare := Hello{Versions: []uint64{1}, MaxFrame: wire.MinFrameLimit}
	checkTrip(t, bare, must(bare.Message()), ParseHello)
	checkTrip(t, welcome, must(welcome.Message()), ParseWelcome)
	resume := Resume{Versions: []uint64{1}, MaxFrame: 65536, Session: "s-123", Token: token, LastReceived: 41}
	checkTrip(t, resume, must(resume.Message()), ParseResume)
	resumed := Resumed{Welcome: welcome, LastReceived: 17}
	checkTrip(t, resumed, must(resumed.Message()), ParseResumed)
	hb := Heartbeat{LastReceived: 99}
	checkTrip(t, hb, hb.Ping(), ParseHeartbeat)
	checkTrip(t, hb, hb.Pong(), ParseHeartbeat)
	bye := Bye{Reason: "shutdown", Resume: true}
	checkTrip(t, bye, must(bye.Message()), ParseBye)
	checkTrip(t, Bye{}, Message{Kind: KindBye, Body: map[string]any{}}, ParseBye)
}

func TestErrorRoundTrip(t *testing.T) {
	e := ErrorBody{
		Code: CodeUnsupportedVersion, Text: "no common version",
		Details: map[string]any{"versions": []any{uint64(1)}},
	}
	m := wireTrip(t, must(NewError(0, 0, e)))
	got, err := ParseError(m)
	if err != nil {
		t.Fatalf("ParseError: %v", err)
	}
	if !reflect.DeepEqual(got, e) {
		t.Fatalf("got %#v, want %#v", got, e)
	}
	if got.Error() != "unsupported_version: no common version" {
		t.Fatalf("Error() = %q", got.Error())
	}
	m = wireTrip(t, must(NewError(3, 2, ErrorBody{Code: "future_code"})))
	if m.ID != 3 || m.ReplyTo != 2 {
		t.Fatalf("IDs lost: %+v", m)
	}
	if got, err := ParseError(m); err != nil || got.Code != "future_code" || got.Error() != "future_code" {
		t.Fatalf("unknown code: %+v, %v", got, err)
	}
}

func TestParseIgnoresUnknownKeys(t *testing.T) {
	m := must(Hello{Versions: []uint64{1}, MaxFrame: 65536}.Message())
	m.Body.(map[string]any)["added_later"] = []any{"anything"}
	if _, err := ParseHello(wireTrip(t, m)); err != nil {
		t.Fatalf("unknown key should be ignored: %v", err)
	}
}

func TestParseRejects(t *testing.T) {
	hello := func(edit func(map[string]any)) Message {
		m := must(Hello{Versions: []uint64{1}, MaxFrame: 65536}.Message())
		edit(m.Body.(map[string]any))
		return m
	}
	welcome := func(edit func(map[string]any)) Message {
		m := must(Welcome{Version: 1, Session: "s", Token: NewResumeToken(), MaxFrame: 65536, HeartbeatMS: 1}.Message())
		edit(m.Body.(map[string]any))
		return m
	}
	tooMany := make([]any, MaxOfferedVersions+1)
	for i := range tooMany {
		tooMany[i] = uint64(i + 1)
	}
	cases := []struct {
		name  string
		parse func(Message) error
		m     Message
	}{
		{"wrong kind", parseErr(ParseHello), Heartbeat{}.Ping()},
		{"body not a map", parseErr(ParseHello), Message{Kind: KindHello, Body: []any{}}},
		{"no body", parseErr(ParseBye), Message{Kind: KindBye}},
		{"versions missing", parseErr(ParseHello), hello(func(b map[string]any) { delete(b, "versions") })},
		{"versions empty", parseErr(ParseHello), hello(func(b map[string]any) { b["versions"] = []any{} })},
		{"version zero", parseErr(ParseHello), hello(func(b map[string]any) { b["versions"] = []any{uint64(0)} })},
		{"version signed", parseErr(ParseHello), hello(func(b map[string]any) { b["versions"] = []any{int64(1)} })},
		{"versions not a list", parseErr(ParseHello), hello(func(b map[string]any) { b["versions"] = uint64(1) })},
		{"too many versions", parseErr(ParseHello), hello(func(b map[string]any) { b["versions"] = tooMany })},
		{"max frame too small", parseErr(ParseHello), hello(func(b map[string]any) { b["max_frame"] = uint64(wire.MinFrameLimit - 1) })},
		{"max frame too big", parseErr(ParseHello), hello(func(b map[string]any) { b["max_frame"] = uint64(wire.MaxFrameLimit + 1) })},
		{"max frame wrong type", parseErr(ParseHello), hello(func(b map[string]any) { b["max_frame"] = "big" })},
		{"client wrong type", parseErr(ParseHello), hello(func(b map[string]any) { b["client"] = uint64(1) })},
		{"version zero in welcome", parseErr(ParseWelcome), welcome(func(b map[string]any) { b["version"] = uint64(0) })},
		{"heartbeat zero", parseErr(ParseWelcome), welcome(func(b map[string]any) { b["heartbeat_ms"] = uint64(0) })},
		{"session empty", parseErr(ParseWelcome), welcome(func(b map[string]any) { b["session"] = "" })},
		{"session too long", parseErr(ParseWelcome), welcome(func(b map[string]any) { b["session"] = string(bytes.Repeat([]byte("s"), MaxSessionLen+1)) })},
		{"token too short", parseErr(ParseWelcome), welcome(func(b map[string]any) { b["token"] = make([]byte, MinTokenLen-1) })},
		{"token not bytes", parseErr(ParseWelcome), welcome(func(b map[string]any) { b["token"] = "secret" })},
		{"resume window missing", parseErr(ParseWelcome), welcome(func(b map[string]any) { delete(b, "resume_window_ms") })},
		{"resumed without ack", parseErr(ParseResumed), func() Message {
			m := must(Resumed{Welcome: Welcome{Version: 1, Session: "s", Token: NewResumeToken(), MaxFrame: 65536, HeartbeatMS: 1}}.Message())
			delete(m.Body.(map[string]any), "last_received")
			return m
		}()},
		{"resume without token", parseErr(ParseResume), func() Message {
			m := must(Resume{Versions: []uint64{1}, MaxFrame: 65536, Session: "s", Token: NewResumeToken()}.Message())
			delete(m.Body.(map[string]any), "token")
			return m
		}()},
		{"heartbeat without ack", parseErr(ParseHeartbeat), Message{Kind: KindPong, Body: map[string]any{}}},
		{"bye resume wrong type", parseErr(ParseBye), Message{Kind: KindBye, Body: map[string]any{"resume": "yes"}}},
		{"error without code", parseErr(ParseError), Message{Kind: KindError, Body: map[string]any{}}},
		{"error text too long", parseErr(ParseError), Message{Kind: KindError, Body: map[string]any{
			"code": "internal", "message": string(bytes.Repeat([]byte("x"), MaxErrorTextLen+1))}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := c.parse(c.m); !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("err = %v, want ErrInvalidMessage", err)
			}
		})
	}
}

func TestBuildersRejectInvalidBodies(t *testing.T) {
	token := NewResumeToken()
	welcome := Welcome{Version: 1, Session: "s", Token: token, MaxFrame: 65536, HeartbeatMS: 1}
	cases := []struct {
		name  string
		build func() (Message, error)
	}{
		{"hello without versions", Hello{MaxFrame: 65536}.Message},
		{"hello with max frame 0", Hello{Versions: []uint64{1}}.Message},
		{"hello with client too long", Hello{Versions: []uint64{1}, MaxFrame: 65536,
			Client: strings.Repeat("c", MaxClientLen+1)}.Message},
		{"welcome with empty session", func() (Message, error) {
			w := welcome
			w.Session = ""
			return w.Message()
		}},
		{"welcome with empty token", func() (Message, error) {
			w := welcome
			w.Token = nil
			return w.Message()
		}},
		{"welcome with heartbeat 0", func() (Message, error) {
			w := welcome
			w.HeartbeatMS = 0
			return w.Message()
		}},
		{"resume with empty token", Resume{Versions: []uint64{1}, MaxFrame: 65536, Session: "s"}.Message},
		{"resumed with max frame 0", func() (Message, error) {
			w := welcome
			w.MaxFrame = 0
			return Resumed{Welcome: w}.Message()
		}},
		{"bye with reason too long", Bye{Reason: strings.Repeat("r", MaxNameLen+1)}.Message},
		{"error without code", func() (Message, error) { return NewError(0, 0, ErrorBody{}) }},
		{"error text too long", func() (Message, error) {
			return NewError(0, 0, ErrorBody{Code: CodeInternal, Text: strings.Repeat("x", MaxErrorTextLen+1)})
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := c.build(); !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("err = %v, want ErrInvalidMessage", err)
			}
		})
	}
}

func TestByeLeavesOutEmptyReason(t *testing.T) {
	m := must(Bye{}.Message())
	if _, ok := m.Body.(map[string]any)["reason"]; ok {
		t.Fatalf("empty reason was written: %#v", m.Body)
	}
}

func parseErr[T any](parse func(Message) (T, error)) func(Message) error {
	return func(m Message) error {
		_, err := parse(m)
		return err
	}
}

func TestNegotiate(t *testing.T) {
	cases := []struct {
		offered, supported []uint64
		want               uint64
		err                error
	}{
		{[]uint64{1}, []uint64{1}, 1, nil},
		{[]uint64{1, 2, 3}, []uint64{2, 3, 4}, 3, nil},
		{[]uint64{3, 1}, []uint64{1, 3}, 3, nil},
		{[]uint64{2}, []uint64{1}, 0, ErrNoCommonVersion},
		{nil, []uint64{1}, 0, ErrNoCommonVersion},
	}
	for _, c := range cases {
		got, err := Negotiate(c.offered, c.supported)
		if got != c.want || !errors.Is(err, c.err) {
			t.Fatalf("Negotiate(%v, %v) = %d, %v; want %d, %v", c.offered, c.supported, got, err, c.want, c.err)
		}
	}
	if v, err := Negotiate([]uint64{Version}, SupportedVersions); v != Version || err != nil {
		t.Fatalf("this package must negotiate its own version: %d, %v", v, err)
	}
}

func TestNewResumeToken(t *testing.T) {
	a, b := NewResumeToken(), NewResumeToken()
	if len(a) != TokenLen || len(a) < MinTokenLen || len(a) > MaxTokenLen {
		t.Fatalf("token length %d", len(a))
	}
	if bytes.Equal(a, b) {
		t.Fatalf("two tokens are equal")
	}
}
