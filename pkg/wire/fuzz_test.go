package wire

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func valueSeeds() []any {
	return []any{
		nil, true, int64(-300), uint64(1 << 40), float32(1.5), 2.25, "héllo", []byte{0, 1},
		[]any{int64(1), "two", []any{nil}},
		map[string]any{"a": int64(1), "b": map[string]any{"c": []byte("d")}},
	}
}

func FuzzUnmarshal(f *testing.F) {
	for _, v := range valueSeeds() {
		b, err := Marshal(v)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		v, err := Unmarshal(b)
		if err != nil {
			return
		}
		// The encoding is canonical, so a value that decodes re-encodes to
		// exactly the input bytes. Comparing bytes also covers NaN floats.
		again, err := Marshal(v)
		if err != nil {
			t.Fatalf("re-encoding a decoded value failed: %v", err)
		}
		if !bytes.Equal(again, b) {
			t.Fatalf("re-encoding changed the bytes:\n in % x\nout % x", b, again)
		}
	})
}

func frameSeeds(f *testing.F) [][]byte {
	fw := NewFrameWriter(nil, 0)
	fw.SetCompressThreshold(16)
	var seeds [][]byte
	for _, p := range [][]byte{nil, []byte("hi"), bytes.Repeat([]byte("abc"), 100)} {
		b, err := fw.AppendFrame(nil, p)
		if err != nil {
			f.Fatal(err)
		}
		seeds = append(seeds, b)
	}
	return seeds
}

// The fuzz limit is MinFrameLimit so the size checks are reachable.
func FuzzParseFrame(f *testing.F) {
	for _, s := range frameSeeds(f) {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := ParseFrame(b, MinFrameLimit)
		if err != nil {
			if !errors.Is(err, ErrMalformed) && !errors.Is(err, ErrFrameTooLarge) {
				t.Fatalf("unexpected error type: %v", err)
			}
			return
		}
		if len(p) > MinFrameLimit {
			t.Fatalf("payload of %d bytes passed a %d-byte limit", len(p), MinFrameLimit)
		}
		// Re-framing the payload must give a frame that parses to the same payload.
		again, err := ParseFrame(AppendFrame(nil, p, 0), MinFrameLimit)
		if err != nil || !bytes.Equal(again, p) {
			t.Fatalf("re-framed payload did not survive: %v", err)
		}
	})
}

func FuzzFrameReader(f *testing.F) {
	seeds := frameSeeds(f)
	f.Add(bytes.Join(seeds, nil))
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		fr := NewFrameReader(bytes.NewReader(b), MinFrameLimit)
		for range len(b) + 1 {
			p, err := fr.ReadFrame()
			if err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
					errors.Is(err, ErrMalformed) || errors.Is(err, ErrFrameTooLarge) {
					return
				}
				t.Fatalf("unexpected error type: %v", err)
			}
			if len(p) > MinFrameLimit {
				t.Fatalf("payload of %d bytes passed a %d-byte limit", len(p), MinFrameLimit)
			}
		}
		t.Fatalf("reader returned more frames than the input could hold")
	})
}
