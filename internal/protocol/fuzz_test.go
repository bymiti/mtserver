package protocol

import (
	"bytes"
	"testing"
)

func FuzzUnmarshal(f *testing.F) {
	seeds := []Message{
		{Kind: KindRequest, ID: 1, Target: Target{TargetRoom, 42}, Name: "join", Body: map[string]any{"seat": uint64(2)}},
		{Kind: KindReply, ID: 2, ReplyTo: 1, Body: []any{"ok", 1.5}},
		{Kind: KindMessage, ID: 3, Target: Target{TargetGame, 7}, Name: "move", Body: []byte{1}},
		must(Hello{Versions: []uint64{1}, MaxFrame: 65536, Client: "c"}.Message()),
		must(Welcome{Version: 1, Session: "s", Token: make([]byte, TokenLen), MaxFrame: 65536, HeartbeatMS: 1}.Message()),
		must(Resume{Versions: []uint64{1}, MaxFrame: 65536, Session: "s", Token: make([]byte, TokenLen), LastReceived: 4}.Message()),
		must(Resumed{Welcome: Welcome{Version: 1, Session: "s", Token: make([]byte, TokenLen), MaxFrame: 65536, HeartbeatMS: 1}}.Message()),
		Heartbeat{LastReceived: 3}.Ping(),
		must(Bye{Reason: "shutdown", Resume: true}.Message()),
		must(NewError(2, 1, ErrorBody{Code: CodeNotFound, Text: "no room", Details: uint64(42)})),
	}
	for _, m := range seeds {
		b, err := m.Marshal()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := Unmarshal(b)
		if err != nil {
			return
		}
		// The envelope and body are canonical: a valid message re-encodes
		// to exactly the bytes it came from.
		again, err := m.Marshal()
		if err != nil {
			t.Fatalf("re-encoding a decoded message failed: %v", err)
		}
		if !bytes.Equal(again, b) {
			t.Fatalf("re-encoding changed the bytes:\n in % x\nout % x", b, again)
		}
		// Body parsers must never panic on any decoded message.
		_, _ = ParseHello(m)
		_, _ = ParseWelcome(m)
		_, _ = ParseResume(m)
		_, _ = ParseResumed(m)
		_, _ = ParseHeartbeat(m)
		_, _ = ParseBye(m)
		_, _ = ParseError(m)
	})
}
