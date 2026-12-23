package sdk

import (
	"context"
	"errors"
	"testing"
)

// recordingHost counts the host calls that reach the server.
type recordingHost struct{ notified int }

func (h *recordingHost) call(context.Context, uint64, string, any) (any, error) { return nil, nil }

func (h *recordingHost) notify(uint64, string, any) error {
	h.notified++
	return nil
}

// TestReservedNamesAreRefused sends messages under names the server keeps
// for itself, in every way a room sends: each fails before anything is sent.
func TestReservedNamesAreRefused(t *testing.T) {
	h := &recordingHost{}
	r := &Room{id: 1, host: h, ctx: t.Context()}
	for way, send := range map[string]func(name string) error{
		"Send":                func(name string) error { return r.Send("ada", name, nil) },
		"SendUnreliable":      func(name string) error { return r.SendUnreliable("ada", name, nil) },
		"Broadcast":           func(name string) error { return r.Broadcast(name, nil) },
		"BroadcastUnreliable": func(name string) error { return r.BroadcastUnreliable(name, nil) },
	} {
		h.notified = 0
		for _, name := range []string{"", "bad\xff", "room.closed", "user.vars.changed"} {
			var e *Error
			if err := send(name); !errors.As(err, &e) || e.Code != CodeBadRequest {
				t.Errorf("%s(%q) = %v, want a bad_request *Error", way, name, err)
			}
		}
		if h.notified != 0 {
			t.Errorf("%s sent %d refused messages", way, h.notified)
		}
		if err := send("state"); err != nil || h.notified != 1 {
			t.Errorf("%s of a good name = %v and sent %d messages, want 1", way, err, h.notified)
		}
	}
}
