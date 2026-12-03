package wire

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"strings"
	"testing"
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
func TestValueGolden(t *testing.T) {
	cases := []struct {
		name string
		v    any
		hex  string
	}{
		{"null", nil, "00"},
		{"false", false, "01"},
		{"true", true, "02"},
		{"int 0", int64(0), "03 00"},
		{"int -1", int64(-1), "03 01"},
		{"int 1", int64(1), "03 02"},
		{"int 300", int64(300), "03 d8 04"},
		{"int min", int64(math.MinInt64), "03 ff ff ff ff ff ff ff ff ff 01"},
		{"uint 300", uint64(300), "04 ac 02"},
		{"uint max", uint64(math.MaxUint64), "04 ff ff ff ff ff ff ff ff ff 01"},
		{"float32 1.5", float32(1.5), "05 3f c0 00 00"},
		{"float64 1.5", 1.5, "06 3f f8 00 00 00 00 00 00"},
		{"string", "hi", "07 02 68 69"},
		{"empty string", "", "07 00"},
		{"bytes", []byte{0xca, 0xfe}, "08 02 ca fe"},
		{"array", []any{true, nil}, "09 02 02 00"},
		{"map", map[string]any{"b": []any{true, nil}, "a": int64(1)},
			"0a 02 01 61 03 02 01 62 09 02 02 00"},
		{"empty map", map[string]any{}, "0a 00"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			want := mustHex(t, c.hex)
			got, err := Marshal(c.v)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("Marshal = % x, want % x", got, want)
			}
			back, err := Unmarshal(want)
			if err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if !reflect.DeepEqual(back, c.v) {
				t.Fatalf("Unmarshal = %#v, want %#v", back, c.v)
			}
		})
	}
}

func TestValueRoundTripNormalizesGoTypes(t *testing.T) {
	in := map[string]any{
		"i":   int(-7),
		"i8":  int8(-8),
		"i16": int16(-16),
		"i32": int32(-32),
		"u":   uint(7),
		"u8":  uint8(8),
		"u16": uint16(16),
		"u32": uint32(32),
		"s":   "héllo, 世界",
		"nested": map[string]any{
			"list": []any{[]any{}, map[string]any{}, []byte{}, "", float32(-0.25)},
		},
	}
	want := map[string]any{
		"i":   int64(-7),
		"i8":  int64(-8),
		"i16": int64(-16),
		"i32": int64(-32),
		"u":   uint64(7),
		"u8":  uint64(8),
		"u16": uint64(16),
		"u32": uint64(32),
		"s":   "héllo, 世界",
		"nested": map[string]any{
			"list": []any{[]any{}, map[string]any{}, []byte{}, "", float32(-0.25)},
		},
	}
	b, err := Marshal(in)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	got, err := Unmarshal(b)
	if err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v\nwant %#v", got, want)
	}
}

func TestFloatBitsSurvive(t *testing.T) {
	nan64 := math.Float64frombits(0x7ff8_0000_dead_beef)
	nan32 := math.Float32frombits(0x7fc0_beef)
	for _, v := range []any{nan64, nan32, math.Inf(-1), math.Copysign(0, -1)} {
		b, err := Marshal(v)
		if err != nil {
			t.Fatalf("Marshal(%v): %v", v, err)
		}
		got, err := Unmarshal(b)
		if err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		switch x := v.(type) {
		case float64:
			if math.Float64bits(got.(float64)) != math.Float64bits(x) {
				t.Fatalf("float64 bits changed: %x", math.Float64bits(got.(float64)))
			}
		case float32:
			if math.Float32bits(got.(float32)) != math.Float32bits(x) {
				t.Fatalf("float32 bits changed: %x", math.Float32bits(got.(float32)))
			}
		}
	}
}

func nest(depth int) any {
	var v any = "leaf"
	for range depth {
		v = []any{v}
	}
	return v
}

func TestDepthLimit(t *testing.T) {
	b, err := Marshal(nest(MaxDepth))
	if err != nil {
		t.Fatalf("Marshal at MaxDepth: %v", err)
	}
	if _, err := Unmarshal(b); err != nil {
		t.Fatalf("Unmarshal at MaxDepth: %v", err)
	}
	if _, err := Marshal(nest(MaxDepth + 1)); !errors.Is(err, ErrTooDeep) {
		t.Fatalf("Marshal past MaxDepth: err = %v, want ErrTooDeep", err)
	}
	deep := append(bytes.Repeat([]byte{TagArray, 1}, MaxDepth+1), TagNull)
	if _, err := Unmarshal(deep); !errors.Is(err, ErrTooDeep) {
		t.Fatalf("Unmarshal past MaxDepth: err = %v, want ErrTooDeep", err)
	}
	// A very deep input must fail cleanly, not exhaust the stack.
	huge := append(bytes.Repeat([]byte{TagMap, 1, 1, 'k'}, 1<<20), TagNull)
	if _, err := Unmarshal(huge); !errors.Is(err, ErrTooDeep) {
		t.Fatalf("Unmarshal of huge nesting: err = %v, want ErrTooDeep", err)
	}
}

func TestMarshalRejects(t *testing.T) {
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	cases := []struct {
		name string
		v    any
		want error
	}{
		{"struct", struct{}{}, ErrUnsupportedType},
		{"typed slice", []string{"a"}, ErrUnsupportedType},
		{"pointer", new(int), ErrUnsupportedType},
		{"bad utf8 string", "\xff", ErrUnsupportedType},
		{"bad utf8 key", map[string]any{"\xff": nil}, ErrUnsupportedType},
		{"nested unsupported", []any{1, complex(1, 2)}, ErrUnsupportedType},
		{"cycle", cyclic, ErrTooDeep},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := Marshal(c.v); !errors.Is(err, c.want) {
				t.Fatalf("err = %v, want %v", err, c.want)
			}
		})
	}
}

func TestUnmarshalRejectsMalformed(t *testing.T) {
	cases := []struct{ name, hex string }{
		{"empty", ""},
		{"unknown tag", "0b"},
		{"unknown high tag", "ff"},
		{"truncated varint", "03 80"},
		{"non-minimal varint", "04 80 00"},
		{"non-minimal zero", "03 80 80 00"},
		{"varint over 64 bits", "04 ff ff ff ff ff ff ff ff ff 02"},
		{"varint too long", "04 ff ff ff ff ff ff ff ff ff ff 01"},
		{"truncated float32", "05 3f c0 00"},
		{"truncated float64", "06 3f f8 00 00 00 00 00"},
		{"string past end", "07 03 68 69"},
		{"string huge length", "07 ff ff ff ff ff ff ff ff 7f"},
		{"invalid utf8", "07 01 ff"},
		{"surrogate in utf8", "07 03 ed a0 80"},
		{"bytes past end", "08 05 00"},
		{"array count past end", "09 03 00 00"},
		{"array huge count", "09 ff ff ff ff 0f"},
		{"array missing element", "09 01"},
		{"map count past end", "0a 02 01 61 00"},
		{"map keys out of order", "0a 02 01 62 00 01 61 00"},
		{"map duplicate keys", "0a 02 01 61 00 01 61 00"},
		{"map key bad utf8", "0a 01 01 ff 00"},
		{"map key missing value", "0a 01 01 61"},
		{"trailing bytes", "00 00"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Unmarshal(mustHex(t, c.hex))
			if !errors.Is(err, ErrMalformed) {
				t.Fatalf("err = %v, want ErrMalformed", err)
			}
		})
	}
}

func TestDecodeValueLeavesRest(t *testing.T) {
	b := mustHex(t, "07 02 68 69 ff ff")
	v, n, err := DecodeValue(b)
	if err != nil || v != "hi" || n != 4 {
		t.Fatalf("DecodeValue = %v, %d, %v; want hi, 4, nil", v, n, err)
	}
}

func TestDecodedBytesDoNotAlias(t *testing.T) {
	b := mustHex(t, "08 02 ca fe")
	v, err := Unmarshal(b)
	if err != nil {
		t.Fatal(err)
	}
	b[2] = 0
	if got := v.([]byte); got[0] != 0xca {
		t.Fatalf("decoded bytes alias the input")
	}
}

// Nested containers that each claim nearly all remaining bytes must not
// multiply into a large allocation before the input runs out.
func TestForgedCountsDoNotDriveAllocation(t *testing.T) {
	const size = 1 << 20
	var b []byte
	for range MaxDepth {
		b = append(b, TagArray)
		b = AppendUvarint(b, uint64(size))
	}
	b = append(b, bytes.Repeat([]byte{0xff}, size)...) // invalid tags
	for _, tag := range []byte{TagArray, TagMap} {
		b[0] = tag
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		if _, err := Unmarshal(b); !errors.Is(err, ErrMalformed) {
			t.Fatalf("tag %#x: err = %v, want ErrMalformed", tag, err)
		}
		runtime.ReadMemStats(&after)
		if got := after.TotalAlloc - before.TotalAlloc; got > 1<<20 {
			t.Fatalf("tag %#x: decoding allocated %d bytes for a %d-byte input", tag, got, len(b))
		}
	}
}

// allocated returns the bytes allocated while f runs.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// container encodes a top-level array or map holding n copies of elem; for
// a map, each entry gets a distinct key.
func container(tag byte, n int, elem []byte) []byte {
	b := AppendUvarint([]byte{tag}, uint64(n))
	for i := range n {
		if tag == TagMap {
			key := fmt.Sprintf("%07d", i) // fixed width keeps keys ascending
			b = AppendUvarint(b, uint64(len(key)))
			b = append(b, key...)
		}
		b = append(b, elem...)
	}
	return b
}

func TestValueLimit(t *testing.T) {
	full := container(TagArray, MaxValues-1, []byte{TagNull})
	if _, err := Unmarshal(full); err != nil {
		t.Fatalf("%d values: %v", MaxValues, err)
	}
	over := container(TagArray, MaxValues, []byte{TagNull})
	if _, err := Unmarshal(over); !errors.Is(err, ErrMalformed) || !errors.Is(err, ErrTooManyValues) {
		t.Fatalf("%d values: err = %v, want ErrMalformed and ErrTooManyValues", MaxValues+1, err)
	}
	// Nested containers share one budget.
	half := container(TagArray, MaxValues/2, []byte{TagNull})
	nested := container(TagArray, 2, half)
	if _, err := Unmarshal(nested); !errors.Is(err, ErrTooManyValues) {
		t.Fatalf("nested: err = %v, want ErrTooManyValues", err)
	}

	if _, err := Marshal(make([]any, MaxValues-1)); err != nil {
		t.Fatalf("Marshal %d values: %v", MaxValues, err)
	}
	if _, err := Marshal(make([]any, MaxValues)); !errors.Is(err, ErrTooManyValues) {
		t.Fatalf("Marshal %d values: err = %v, want ErrTooManyValues", MaxValues+1, err)
	}
	inner := make([]any, MaxValues/2)
	if _, err := Marshal(map[string]any{"a": inner, "b": inner}); !errors.Is(err, ErrTooManyValues) {
		t.Fatalf("Marshal nested: err = %v, want ErrTooManyValues", err)
	}
}

// maxDecodeAlloc bounds what decoding any input may allocate beyond a copy
// of the input itself, whatever the input's size.
const maxDecodeAlloc = 16 << 20

// Dense inputs pack the most values into the fewest bytes. Decoding them
// must stay within a fixed bound, not grow with the input.
func TestDenseInputAllocationIsBounded(t *testing.T) {
	shapes := []struct {
		name string
		b    []byte
	}{
		{"nulls", container(TagArray, MaxValues-1, []byte{TagNull})},
		{"empty arrays", container(TagArray, MaxValues-1, []byte{TagArray, 0})},
		{"empty maps", container(TagArray, MaxValues-1, []byte{TagMap, 0})},
		{"one-entry maps", container(TagArray, MaxValues/2-1, []byte{TagMap, 1, 0, TagNull})},
		{"map of nulls", container(TagMap, MaxValues-1, []byte{TagNull})},
		{"over the limit", container(TagArray, 1<<20, []byte{TagMap, 0})},
		// Counts inside the limit that the input cannot back.
		{"forged array count", append(AppendUvarint([]byte{TagArray}, MaxValues-1), bytes.Repeat([]byte{0xff}, MaxValues)...)},
		{"forged map count", append(AppendUvarint([]byte{TagMap}, MaxValues-1), bytes.Repeat([]byte{0xff}, MaxValues)...)},
	}
	for _, s := range shapes {
		got := allocated(func() { _, _ = Unmarshal(s.b) })
		t.Logf("%s: %d input bytes, %d allocated", s.name, len(s.b), got)
		if got > maxDecodeAlloc+uint64(len(s.b)) {
			t.Fatalf("%s: decoding %d bytes allocated %d", s.name, len(s.b), got)
		}
	}
}
