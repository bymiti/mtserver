package wire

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
)

// vector is one case of a file in testdata/vectors, which every client of
// the encoding tests against.
type vector struct {
	Name    string
	Hex     string
	Value   any
	Invalid bool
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

func TestValueVectors(t *testing.T) {
	for _, c := range readVectors(t, "values.json") {
		t.Run(c.Name, func(t *testing.T) {
			b := mustHex(t, c.Hex)
			got, err := Unmarshal(b)
			if c.Invalid {
				if !errors.Is(err, ErrMalformed) {
					t.Fatalf("Unmarshal = %#v, %v; want ErrMalformed", got, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			want := vectorValue(t, c.Value)
			// NaN differs from itself, so its cases rest on the bytes below.
			if !isNaN(want) && !reflect.DeepEqual(got, want) {
				t.Fatalf("Unmarshal = %#v, want %#v", got, want)
			}
			for _, v := range []any{want, got} {
				if enc, err := Marshal(v); err != nil || !bytes.Equal(enc, b) {
					t.Fatalf("Marshal(%#v) = % x, %v; want % x", v, enc, err, b)
				}
			}
		})
	}
}

func isNaN(v any) bool {
	switch f := v.(type) {
	case float32:
		return math.IsNaN(float64(f))
	case float64:
		return math.IsNaN(f)
	}
	return false
}

func TestFrameVectors(t *testing.T) {
	for _, c := range readVectors(t, "frames.json") {
		t.Run(c.Name, func(t *testing.T) {
			b := mustHex(t, c.Hex)
			got, err := ParseFrame(b, 0)
			if c.Invalid {
				if !errors.Is(err, ErrMalformed) && !errors.Is(err, ErrFrameTooLarge) {
					t.Fatalf("ParseFrame = % x, %v; want an error", got, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseFrame: %v", err)
			}
			frame, _ := c.Value.(map[string]any)
			payload, _ := frame["payload"].(string)
			want := mustHex(t, payload)
			if !bytes.Equal(got, want) {
				t.Fatalf("ParseFrame = % x, want % x", got, want)
			}
			if frame["deflate"] == true {
				return // the same payload can compress to other bytes
			}
			if enc := AppendFrame(nil, want, 0); !bytes.Equal(enc, b) {
				t.Fatalf("AppendFrame = % x, want % x", enc, b)
			}
		})
	}
}
