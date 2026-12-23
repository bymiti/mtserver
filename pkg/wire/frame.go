package wire

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
)

// HeaderSize is the size of a frame header: a 4-byte big-endian payload
// length followed by a flags byte.
const HeaderSize = 5

// Frame size limits, counted in payload bytes. The limit applies both to the
// payload on the wire and, for a compressed frame, to the payload after
// decompression.
const (
	// MaxFrameLimit is the largest frame size any peer may allow.
	MaxFrameLimit = 16 << 20
	// MinFrameLimit is the smallest frame size a peer may announce; every
	// peer accepts frames at least this large.
	MinFrameLimit = 4 << 10
	// DefaultMaxFrame is the frame size used until the handshake settles one.
	DefaultMaxFrame = 1 << 20
)

// Flags is the flags byte of a frame header.
type Flags byte

// FlagDeflate marks a payload compressed with raw DEFLATE (RFC 1951).
const FlagDeflate Flags = 0x01

// knownFlags holds every defined flag bit; any other bit makes a frame invalid.
const knownFlags = FlagDeflate

// ErrFrameTooLarge reports a frame whose payload is larger than the limit.
var ErrFrameTooLarge = errors.New("wire: frame too large")

// clampMax turns a requested limit into one inside the allowed range; zero
// or less means DefaultMaxFrame.
func clampMax(n int) int {
	switch {
	case n <= 0:
		return DefaultMaxFrame
	case n < MinFrameLimit:
		return MinFrameLimit
	case n > MaxFrameLimit:
		return MaxFrameLimit
	}
	return n
}

// AppendFrame appends a frame holding payload, stored as given, with flags.
// It does not compress; the caller sets FlagDeflate only for a payload that
// is already compressed.
func AppendFrame(dst, payload []byte, flags Flags) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(payload)))
	dst = append(dst, byte(flags))
	return append(dst, payload...)
}

// ParseFrame decodes one whole frame from b, as used by transports that keep
// message boundaries (one WebSocket message per frame).
// b must hold exactly one frame. It returns the payload, decompressed if the
// frame was compressed.
func ParseFrame(b []byte, maxSize int) ([]byte, error) {
	maxSize = clampMax(maxSize)
	if len(b) < HeaderSize {
		return nil, fmt.Errorf("%w: truncated frame header", ErrMalformed)
	}
	length, flags, err := parseHeader(b[:HeaderSize], maxSize)
	if err != nil {
		return nil, err
	}
	if uint64(len(b)-HeaderSize) != uint64(length) {
		return nil, fmt.Errorf("%w: frame length %d does not match %d payload bytes",
			ErrMalformed, length, len(b)-HeaderSize)
	}
	return finishPayload(append([]byte{}, b[HeaderSize:]...), flags, maxSize)
}

func parseHeader(h []byte, maxSize int) (uint32, Flags, error) {
	length := binary.BigEndian.Uint32(h)
	flags := Flags(h[4])
	if flags&^knownFlags != 0 {
		return 0, 0, fmt.Errorf("%w: unknown frame flags 0x%02x", ErrMalformed, byte(flags))
	}
	if uint64(length) > uint64(maxSize) {
		return 0, 0, fmt.Errorf("%w: %d bytes, limit %d", ErrFrameTooLarge, length, maxSize)
	}
	return length, flags, nil
}

func finishPayload(p []byte, flags Flags, maxSize int) ([]byte, error) {
	if flags&FlagDeflate == 0 {
		return p, nil
	}
	return inflate(p, maxSize)
}

// inflate decompresses a raw DEFLATE payload, refusing output larger than
// maxSize and any bytes after the end of the compressed stream.
func inflate(p []byte, maxSize int) ([]byte, error) {
	src := bytes.NewReader(p)
	zr := flate.NewReader(src)
	defer func() { _ = zr.Close() }()
	out, err := io.ReadAll(io.LimitReader(zr, int64(maxSize)+1))
	if err != nil {
		return nil, fmt.Errorf("%w: bad compressed payload: %w", ErrMalformed, err)
	}
	if len(out) > maxSize {
		return nil, fmt.Errorf("%w: decompressed payload over %d bytes", ErrFrameTooLarge, maxSize)
	}
	if src.Len() != 0 {
		return nil, fmt.Errorf("%w: %d bytes after compressed payload", ErrMalformed, src.Len())
	}
	return out, nil
}

// FrameReader reads frames from a byte stream such as a TCP connection or a
// Unix socket. It is not safe for concurrent use.
type FrameReader struct {
	r    io.Reader
	max  int
	size int // payload bytes of the last frame, as received
	hdr  [HeaderSize]byte
}

// NewFrameReader returns a reader that accepts frames up to maxSize payload
// bytes. A maxSize of zero or less means DefaultMaxFrame; values outside
// MinFrameLimit..MaxFrameLimit are clamped into that range.
func NewFrameReader(r io.Reader, maxSize int) *FrameReader {
	return &FrameReader{r: r, max: clampMax(maxSize)}
}

// SetMaxSize changes the frame size limit, clamped as in NewFrameReader.
func (fr *FrameReader) SetMaxSize(n int) { fr.max = clampMax(n) }

// MaxSize returns the current frame size limit.
func (fr *FrameReader) MaxSize() int { return fr.max }

// WireSize returns the payload size of the last frame read, as it was on
// the wire: before decompression, for a compressed frame.
func (fr *FrameReader) WireSize() int { return fr.size }

// ReadFrame reads the next frame and returns its payload, decompressed if the
// frame was compressed. It returns io.EOF only when the stream ends cleanly
// between frames, and io.ErrUnexpectedEOF when it ends inside one. The
// returned slice is never reused by the reader.
func (fr *FrameReader) ReadFrame() ([]byte, error) {
	if _, err := io.ReadFull(fr.r, fr.hdr[:]); err != nil {
		return nil, err
	}
	length, flags, err := parseHeader(fr.hdr[:], fr.max)
	if err != nil {
		return nil, err
	}
	fr.size = int(length)
	p, err := readPayload(fr.r, fr.size)
	if err != nil {
		return nil, err
	}
	return finishPayload(p, flags, fr.max)
}

// readChunk is the most payload memory a reader reserves ahead of the bytes
// that have arrived. Larger payloads grow as they are read, so a peer that
// sends only a header cannot hold a whole frame's worth of memory.
const readChunk = 64 << 10

// readPayload reads exactly n bytes from r, growing the buffer at most
// twofold over the bytes received so far.
func readPayload(r io.Reader, n int) ([]byte, error) {
	p := make([]byte, 0, min(n, readChunk))
	for len(p) < n {
		have := len(p)
		next := have + min(n-have, max(have, readChunk))
		p = slices.Grow(p, next-have)[:next]
		if _, err := io.ReadFull(r, p[have:]); err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
	}
	return p, nil
}

// FrameWriter writes frames to a byte stream, or builds whole frames for
// transports that keep message boundaries. It is not safe for concurrent use.
type FrameWriter struct {
	w           io.Writer
	max         int
	compressMin int
	zw          *flate.Writer
	zbuf        bytes.Buffer
	buf         []byte
}

// NewFrameWriter returns a writer that refuses payloads over maxSize bytes,
// clamped as in NewFrameReader. Set maxSize to the limit the peer announced.
// Compression is off until SetCompressThreshold turns it on.
func NewFrameWriter(w io.Writer, maxSize int) *FrameWriter {
	return &FrameWriter{w: w, max: clampMax(maxSize)}
}

// SetMaxSize changes the frame size limit, clamped as in NewFrameReader.
func (fw *FrameWriter) SetMaxSize(n int) { fw.max = clampMax(n) }

// SetCompressThreshold makes the writer try DEFLATE on payloads of at least n
// bytes, keeping the compressed form only when it is smaller. Zero or less
// turns compression off.
func (fw *FrameWriter) SetCompressThreshold(n int) { fw.compressMin = n }

// AppendFrame appends one frame holding payload to dst, compressing it when
// the threshold allows. It fails with ErrFrameTooLarge when payload is over
// the limit.
func (fw *FrameWriter) AppendFrame(dst, payload []byte) ([]byte, error) {
	if len(payload) > fw.max {
		return dst, fmt.Errorf("%w: %d bytes, limit %d", ErrFrameTooLarge, len(payload), fw.max)
	}
	if fw.compressMin > 0 && len(payload) >= fw.compressMin {
		z, err := fw.deflate(payload)
		if err != nil {
			return dst, err
		}
		small := len(z) < len(payload)
		if small {
			dst = AppendFrame(dst, z, FlagDeflate)
		}
		// z aliases zbuf, so zbuf is released only after z was copied.
		if fw.zbuf.Cap() > keepBuffer {
			fw.zbuf = bytes.Buffer{}
		}
		if small {
			return dst, nil
		}
	}
	return AppendFrame(dst, payload, 0), nil
}

// keepBuffer is the largest scratch buffer a FrameWriter keeps between
// frames. A bigger one, grown by an occasional large frame, is released, so
// an idle writer does not hold memory sized for its largest frame ever.
const keepBuffer = 64 << 10

// WriteFrame writes one frame holding payload with a single Write call.
func (fw *FrameWriter) WriteFrame(payload []byte) error {
	b, err := fw.AppendFrame(fw.buf[:0], payload)
	if err != nil {
		return err
	}
	_, err = fw.w.Write(b)
	if cap(b) <= keepBuffer {
		fw.buf = b
	} else {
		fw.buf = nil
	}
	return err
}

func (fw *FrameWriter) deflate(p []byte) ([]byte, error) {
	fw.zbuf.Reset()
	if fw.zw == nil {
		zw, err := flate.NewWriter(&fw.zbuf, flate.DefaultCompression)
		if err != nil {
			return nil, err
		}
		fw.zw = zw
	} else {
		fw.zw.Reset(&fw.zbuf)
	}
	if _, err := fw.zw.Write(p); err != nil {
		return nil, err
	}
	if err := fw.zw.Close(); err != nil {
		return nil, err
	}
	return fw.zbuf.Bytes(), nil
}
