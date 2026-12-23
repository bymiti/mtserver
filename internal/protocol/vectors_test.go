package protocol

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"

	"github.com/bymiti/mtserver/pkg/wire"
)

// vector is one case of testdata/vectors/messages.json, which every client
// of the protocol tests against.
type vector struct {
	Name    string
	Hex     string
	Invalid bool
	Value   struct {
		Kind    string
		ID      string
		ReplyTo string `json:"reply_to"`
		Target  map[string]string
		Name    string
		Body    any
	}
}

// readVectors reads the cases in one file of testdata/vectors, whose README
// describes the format.
func readVectors(t *testing.T, file string) []vector {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "testdata", "vectors", file))
	if err != nil {
		t.Fatal(err)
	}
	var out []vector
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	if len(out) == 0 {
		t.Fatalf("%s holds no cases", file)
	}
	return out
}

// vectorValue turns a value as the vector files write it into the Go value
// it stands for.
func vectorValue(t *testing.T, v any) any {
	t.Helper()
	switch x := v.(type) {
	case nil, bool, string:
		return x
	case []any:
		out := make([]any, len(x))
		for i, el := range x {
			out[i] = vectorValue(t, el)
		}
		return out
	case map[string]any:
		if len(x) == 1 {
			for typ, arg := range x {
				return typedVectorValue(t, typ, arg)
			}
		}
	}
	t.Fatalf("not a value in the vector format: %v", v)
	return nil
}

func typedVectorValue(t *testing.T, typ string, arg any) any {
	t.Helper()
	if m, ok := arg.(map[string]any); ok && typ == "map" {
		out := make(map[string]any, len(m))
		for k, el := range m {
			out[k] = vectorValue(t, el)
		}
		return out
	}
	s, ok := arg.(string)
	if !ok {
		t.Fatalf("%s holds %v, not a string", typ, arg)
	}
	var v any
	var err error
	var bits uint64
	switch typ {
	case "int":
		v, err = strconv.ParseInt(s, 10, 64)
	case "uint":
		v, err = strconv.ParseUint(s, 10, 64)
	case "f32":
		bits, err = strconv.ParseUint(s, 16, 32)
		v = math.Float32frombits(uint32(bits))
	case "f64":
		bits, err = strconv.ParseUint(s, 16, 64)
		v = math.Float64frombits(bits)
	case "bytes":
		v, err = hex.DecodeString(s)
	default:
		t.Fatalf("unknown type %q", typ)
	}
	if err != nil {
		t.Fatalf("%s %q: %v", typ, s, err)
	}
	return v
}

// message returns the message a valid case stands for.
func (c vector) message(t *testing.T) Message {
	t.Helper()
	id := func(s string) uint64 {
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	v := c.Value
	m := Message{ID: id(v.ID), ReplyTo: id(v.ReplyTo), Name: v.Name, Body: vectorValue(t, v.Body)}
	for kind, name := range kindNames {
		if name == v.Kind {
			m.Kind = kind
		}
	}
	if s, ok := v.Target["room"]; ok {
		m.Target = Target{Type: TargetRoom, ID: id(s)}
	}
	if s, ok := v.Target["game"]; ok {
		m.Target = Target{Type: TargetGame, ID: id(s)}
	}
	return m
}

func TestMessageVectors(t *testing.T) {
	for _, c := range readVectors(t, "messages.json") {
		t.Run(c.Name, func(t *testing.T) {
			b := mustHex(t, c.Hex)
			got, err := Unmarshal(b)
			if c.Invalid {
				if !errors.Is(err, wire.ErrMalformed) && !errors.Is(err, ErrInvalidMessage) {
					t.Fatalf("Unmarshal = %#v, %v; want an error", got, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			want := c.message(t)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("Unmarshal = %#v\nwant %#v", got, want)
			}
			if enc, err := want.Marshal(); err != nil || !bytes.Equal(enc, b) {
				t.Fatalf("Marshal = % x, %v\nwant % x", enc, err, b)
			}
		})
	}
}
