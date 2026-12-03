package protocol

import (
	"bytes"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/goforgames/gopherserver/pkg/wire"
)

func mustHex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatalf("bad hex %q: %v", s, err)
	}
	return b
}

// The golden vectors below are the worked examples in docs/protocol.md.
func TestMessageGolden(t *testing.T) {
	cases := []struct {
		name string
		m    Message
		hex  string
	}{
		{
			"request to a room",
			Message{Kind: KindRequest, ID: 1, Target: Target{TargetRoom, 42}, Name: "join",
				Body: map[string]any{"seat": uint64(2)}},
			"05 01 00 01 2a 04 6a6f696e 0a 01 04 73656174 04 02",
		},
		{
			"hello",
			must(Hello{Versions: []uint64{1}, MaxFrame: 65536}.Message()),
			"01 00 00 00 00 0a 02 09 6d61785f6672616d65 04 808004 08 76657273696f6e73 09 01 04 01",
		},
		{
			"reply with no body",
			Message{Kind: KindReply, ID: 7, ReplyTo: 1},
			"06 07 01 00 00 00",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			want := mustHex(t, c.hex)
			got, err := c.m.Marshal()
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("Marshal = % x\nwant      % x", got, want)
			}
			back, err := Unmarshal(want)
			if err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if !reflect.DeepEqual(back, c.m) {
				t.Fatalf("Unmarshal = %#v, want %#v", back, c.m)
			}
		})
	}
}

func TestMessageRoundTrip(t *testing.T) {
	msgs := []Message{
		{Kind: KindRequest, ID: 1, Name: "rooms.list"},
		{Kind: KindMessage, ID: 1 << 40, Target: Target{TargetGame, 1<<64 - 1}, Name: "chat",
			Body: map[string]any{"text": "gg", "to": []any{int64(-1), nil}}},
		{Kind: KindMessage, ID: 9, Target: Target{TargetRoom, 1}, Name: "move", Body: []byte{1, 2}},
		{Kind: KindReply, ID: 2, ReplyTo: 1, Target: Target{TargetRoom, 3}, Body: true},
		{Kind: KindError, ID: 3, ReplyTo: 4, Body: map[string]any{"code": "not_found"}},
		{Kind: KindError, Body: map[string]any{"code": "bad_frame"}},
		// An error with an ID that answers no request is an unsolicited
		// session error, numbered and replayed like any session message.
		{Kind: KindError, ID: 5, Body: map[string]any{"code": "internal"}},
		{Kind: KindPing, Body: map[string]any{"last_received": uint64(0)}},
		{Kind: KindBye},
	}
	for _, m := range msgs {
		b, err := m.Marshal()
		if err != nil {
			t.Fatalf("Marshal(%v): %v", m.Kind, err)
		}
		got, err := Unmarshal(b)
		if err != nil {
			t.Fatalf("Unmarshal(%v): %v", m.Kind, err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Fatalf("round trip changed the message:\n got %#v\nwant %#v", got, m)
		}
	}
}

func TestValidateRejects(t *testing.T) {
	cases := []struct {
		name string
		m    Message
	}{
		{"unknown kind", Message{Kind: 0}},
		{"unknown high kind", Message{Kind: 200}},
		{"control with ID", Message{Kind: KindHello, ID: 1}},
		{"control with reply ID", Message{Kind: KindPong, ReplyTo: 1}},
		{"control with target", Message{Kind: KindBye, Target: Target{TargetRoom, 1}}},
		{"control with name", Message{Kind: KindPing, Name: "x"}},
		{"request without ID", Message{Kind: KindRequest, Name: "x"}},
		{"request without name", Message{Kind: KindRequest, ID: 1}},
		{"request with reply ID", Message{Kind: KindRequest, ID: 1, ReplyTo: 1, Name: "x"}},
		{"message without ID", Message{Kind: KindMessage, Name: "x"}},
		{"reply without reply ID", Message{Kind: KindReply, ID: 1}},
		{"reply without ID", Message{Kind: KindReply, ReplyTo: 1}},
		{"reply with name", Message{Kind: KindReply, ID: 1, ReplyTo: 1, Name: "x"}},
		{"error with name", Message{Kind: KindError, Name: "x"}},
		{"error answering without ID", Message{Kind: KindError, ReplyTo: 1}},
		{"unknown target type", Message{Kind: KindRequest, ID: 1, Name: "x", Target: Target{3, 1}}},
		{"target ID without type", Message{Kind: KindRequest, ID: 1, Name: "x", Target: Target{TargetNone, 1}}},
		{"room ID zero", Message{Kind: KindRequest, ID: 1, Name: "x", Target: Target{TargetRoom, 0}}},
		{"game ID zero", Message{Kind: KindMessage, ID: 1, Name: "x", Target: Target{TargetGame, 0}}},
		{"name too long", Message{Kind: KindRequest, ID: 1, Name: strings.Repeat("n", MaxNameLen+1)}},
		{"name not UTF-8", Message{Kind: KindRequest, ID: 1, Name: "\xff"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := c.m.Marshal(); !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("err = %v, want ErrInvalidMessage", err)
			}
		})
	}
	if _, err := (&Message{Kind: KindRequest, ID: 1, Name: "x", Body: struct{}{}}).Marshal(); !errors.Is(err, wire.ErrUnsupportedType) {
		t.Fatalf("unsupported body: err = %v", err)
	}
}

func TestUnmarshalRejects(t *testing.T) {
	cases := []struct {
		name, hex string
		want      error
	}{
		{"empty", "", wire.ErrMalformed},
		{"only kind", "05", wire.ErrMalformed},
		{"non-minimal ID", "05 81 00 00 00 01 78 00", wire.ErrMalformed},
		{"missing target", "05 01 00", wire.ErrMalformed},
		{"missing target ID", "05 01 00 01", wire.ErrMalformed},
		{"missing name", "05 01 00 00", wire.ErrMalformed},
		{"name past end", "05 01 00 00 05 78", wire.ErrMalformed},
		{"name over limit", "05 01 00 00 ff 01", wire.ErrMalformed},
		{"missing body", "05 01 00 00 01 78", wire.ErrMalformed},
		{"trailing bytes", "05 01 00 00 01 78 00 00", wire.ErrMalformed},
		{"bad body", "05 01 00 00 01 78 0b", wire.ErrMalformed},
		{"body nested too deep", "07 01 00 00 01 78 " + strings.Repeat("09 01 ", wire.MaxDepth+1) + "00", wire.ErrMalformed},
		{"unknown kind", "00 00 00 00 00 00", ErrInvalidMessage},
		{"unknown target type", "05 01 00 07 01 01 78 00", ErrInvalidMessage},
		{"control with ID", "09 01 00 00 00 00", ErrInvalidMessage},
		{"name not UTF-8", "05 01 00 00 01 ff 00", ErrInvalidMessage},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := Unmarshal(mustHex(t, c.hex)); !errors.Is(err, c.want) {
				t.Fatalf("err = %v, want %v", err, c.want)
			}
		})
	}
}

func TestKindString(t *testing.T) {
	if KindResumed.String() != "resumed" || Kind(99).String() != "kind(99)" {
		t.Fatalf("unexpected kind names: %s, %s", KindResumed, Kind(99))
	}
}
