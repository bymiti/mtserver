package wire

import (
	"bytes"
	"compress/flate"
	"errors"
	"io"
	"testing"
)

func deflateRaw(t testing.TB, p []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw, err := flate.NewWriter(&buf, flate.BestCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := zw.Write(p); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// This is the worked frame example in docs/protocol.md.
func TestFrameGolden(t *testing.T) {
	payload := mustHex(t, "07 02 68 69")
	want := mustHex(t, "00 00 00 04 00 07 02 68 69")
	if got := AppendFrame(nil, payload, 0); !bytes.Equal(got, want) {
		t.Fatalf("AppendFrame = % x, want % x", got, want)
	}
	got, err := ParseFrame(want, 0)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("ParseFrame = % x, %v", got, err)
	}
}

func TestFrameStreamRoundTrip(t *testing.T) {
	payloads := [][]byte{
		{},
		[]byte("hello"),
		bytes.Repeat([]byte("compressible "), 500),
		bytes.Repeat([]byte{0xab}, 10),
	}
	var stream bytes.Buffer
	fw := NewFrameWriter(&stream, 0)
	fw.SetCompressThreshold(64)
	for _, p := range payloads {
		if err := fw.WriteFrame(p); err != nil {
			t.Fatalf("WriteFrame: %v", err)
		}
	}
	// The repeated payload must have gone out compressed.
	if raw := stream.Bytes(); bytes.Count(raw, []byte("compressible")) > 2 {
		t.Fatalf("large repetitive payload was not compressed")
	}
	fr := NewFrameReader(&stream, 0)
	for i, want := range payloads {
		got, err := fr.ReadFrame()
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("frame %d: got %d bytes, want %d", i, len(got), len(want))
		}
	}
	if _, err := fr.ReadFrame(); !errors.Is(err, io.EOF) {
		t.Fatalf("after last frame: err = %v, want io.EOF", err)
	}
}

func TestWriterKeepsIncompressiblePayloadPlain(t *testing.T) {
	fw := NewFrameWriter(nil, 0)
	fw.SetCompressThreshold(1)
	payload := []byte{0x01, 0x02, 0x03}
	b, err := fw.AppendFrame(nil, payload)
	if err != nil {
		t.Fatal(err)
	}
	if Flags(b[4]) != 0 || !bytes.Equal(b[HeaderSize:], payload) {
		t.Fatalf("short payload should stay uncompressed: % x", b)
	}
}

func TestReaderTruncation(t *testing.T) {
	frame := AppendFrame(nil, []byte("abcdef"), 0)
	for _, cut := range []int{1, HeaderSize - 1, HeaderSize, len(frame) - 1} {
		fr := NewFrameReader(bytes.NewReader(frame[:cut]), 0)
		if _, err := fr.ReadFrame(); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("cut at %d: err = %v, want io.ErrUnexpectedEOF", cut, err)
		}
	}
}

func TestFrameLimits(t *testing.T) {
	over := AppendFrame(nil, make([]byte, MinFrameLimit+1), 0)
	fr := NewFrameReader(bytes.NewReader(over), MinFrameLimit)
	if _, err := fr.ReadFrame(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("reader: err = %v, want ErrFrameTooLarge", err)
	}
	if _, err := ParseFrame(over, MinFrameLimit); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("ParseFrame: err = %v, want ErrFrameTooLarge", err)
	}
	fw := NewFrameWriter(io.Discard, MinFrameLimit)
	if err := fw.WriteFrame(make([]byte, MinFrameLimit+1)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("writer: err = %v, want ErrFrameTooLarge", err)
	}
	// A header claiming 4 GiB is refused before anything is allocated.
	huge := []byte{0xff, 0xff, 0xff, 0xff, 0x00}
	if _, err := NewFrameReader(bytes.NewReader(huge), 0).ReadFrame(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("huge header: err = %v, want ErrFrameTooLarge", err)
	}
}

func TestLimitIsClamped(t *testing.T) {
	cases := map[int]int{
		-1:                DefaultMaxFrame,
		0:                 DefaultMaxFrame,
		1:                 MinFrameLimit,
		MaxFrameLimit + 1: MaxFrameLimit,
		64 << 10:          64 << 10,
	}
	for in, want := range cases {
		if got := NewFrameReader(nil, in).MaxSize(); got != want {
			t.Fatalf("NewFrameReader(%d).MaxSize() = %d, want %d", in, got, want)
		}
	}
}

func TestCompressedFrameLimits(t *testing.T) {
	// Small on the wire, but inflates past the limit.
	bomb := deflateRaw(t, make([]byte, MinFrameLimit+1))
	frame := AppendFrame(nil, bomb, FlagDeflate)
	if _, err := ParseFrame(frame, MinFrameLimit); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("bomb: err = %v, want ErrFrameTooLarge", err)
	}
	exact := deflateRaw(t, make([]byte, MinFrameLimit))
	if p, err := ParseFrame(AppendFrame(nil, exact, FlagDeflate), MinFrameLimit); err != nil || len(p) != MinFrameLimit {
		t.Fatalf("payload at the limit: %d bytes, %v", len(p), err)
	}
}

func TestFrameRejectsMalformed(t *testing.T) {
	good := deflateRaw(t, []byte("payload"))
	cases := []struct {
		name  string
		frame []byte
	}{
		{"short header", []byte{0, 0, 0}},
		{"unknown flag", AppendFrame(nil, []byte("x"), 0x02)},
		{"reserved high flag", AppendFrame(nil, []byte("x"), 0x80)},
		{"length longer than data", append(AppendFrame(nil, []byte("abc"), 0)[:HeaderSize], 'a')},
		{"length shorter than data", append(AppendFrame(nil, []byte("abc"), 0), 'd')},
		{"empty compressed payload", AppendFrame(nil, nil, FlagDeflate)},
		{"corrupt compressed payload", AppendFrame(nil, []byte{0xff, 0xff, 0xff}, FlagDeflate)},
		{"bytes after compressed stream", AppendFrame(nil, append(append([]byte{}, good...), 0), FlagDeflate)},
		{"truncated compressed stream", AppendFrame(nil, good[:len(good)-1], FlagDeflate)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := ParseFrame(c.frame, 0); !errors.Is(err, ErrMalformed) {
				t.Fatalf("err = %v, want ErrMalformed", err)
			}
		})
	}
}
