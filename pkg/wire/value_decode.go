package wire

import (
	"encoding/binary"
	"fmt"
	"math"
	"unicode/utf8"
)

// Unmarshal decodes exactly one value from b. Trailing bytes are an error.
//
// Decoded values use these Go types: nil, bool, int64, uint64, float32,
// float64, string, []byte, []any and map[string]any. Decoded strings and
// byte slices never alias b.
func Unmarshal(b []byte) (any, error) {
	v, n, err := DecodeValue(b)
	if err != nil {
		return nil, err
	}
	if n != len(b) {
		return nil, fmt.Errorf("%w: %d trailing bytes", ErrMalformed, len(b)-n)
	}
	return v, nil
}

// DecodeValue decodes one value from the start of b and returns it with the
// number of bytes it used. Bytes after the value are left alone.
func DecodeValue(b []byte) (any, int, error) {
	return decodeValue(b, 0)
}

func decodeValue(b []byte, depth int) (any, int, error) {
	if len(b) == 0 {
		return nil, 0, fmt.Errorf("%w: missing value", ErrMalformed)
	}
	tag, rest := b[0], b[1:]
	switch tag {
	case TagNull:
		return nil, 1, nil
	case TagFalse:
		return false, 1, nil
	case TagTrue:
		return true, 1, nil
	case TagInt:
		u, n, err := ReadUvarint(rest)
		if err != nil {
			return nil, 0, err
		}
		return unzigzag(u), 1 + n, nil
	case TagUint:
		u, n, err := ReadUvarint(rest)
		if err != nil {
			return nil, 0, err
		}
		return u, 1 + n, nil
	case TagFloat32:
		if len(rest) < 4 {
			return nil, 0, fmt.Errorf("%w: truncated float32", ErrMalformed)
		}
		return math.Float32frombits(binary.BigEndian.Uint32(rest)), 5, nil
	case TagFloat64:
		if len(rest) < 8 {
			return nil, 0, fmt.Errorf("%w: truncated float64", ErrMalformed)
		}
		return math.Float64frombits(binary.BigEndian.Uint64(rest)), 9, nil
	case TagString:
		s, n, err := readString(rest)
		if err != nil {
			return nil, 0, err
		}
		return s, 1 + n, nil
	case TagBytes:
		raw, n, err := readLengthPrefixed(rest)
		if err != nil {
			return nil, 0, err
		}
		return append([]byte{}, raw...), 1 + n, nil
	case TagArray:
		return decodeArray(rest, depth+1)
	case TagMap:
		return decodeMap(rest, depth+1)
	default:
		return nil, 0, fmt.Errorf("%w: unknown type tag 0x%02x", ErrMalformed, tag)
	}
}

// preallocLimit caps how many elements a decoder reserves room for up
// front. Larger containers grow as their elements are decoded, so memory
// follows the input actually read, not the count it claims.
const preallocLimit = 16

// readCount reads an element count and checks it against the bytes left.
// Every element takes at least one byte.
func readCount(b []byte) (int, int, error) {
	c, n, err := ReadUvarint(b)
	if err != nil {
		return 0, 0, err
	}
	if c > uint64(len(b)-n) {
		return 0, 0, fmt.Errorf("%w: count %d exceeds remaining input", ErrMalformed, c)
	}
	return int(c), n, nil
}

// errTooDeepInput reports input nested past MaxDepth. It matches both
// ErrMalformed and ErrTooDeep.
var errTooDeepInput = fmt.Errorf("%w: %w", ErrMalformed, ErrTooDeep)

func decodeArray(b []byte, depth int) (any, int, error) {
	if depth > MaxDepth {
		return nil, 0, errTooDeepInput
	}
	count, off, err := readCount(b)
	if err != nil {
		return nil, 0, err
	}
	arr := make([]any, 0, min(count, preallocLimit))
	for range count {
		v, n, err := decodeValue(b[off:], depth)
		if err != nil {
			return nil, 0, err
		}
		arr = append(arr, v)
		off += n
	}
	return arr, 1 + off, nil
}

func decodeMap(b []byte, depth int) (any, int, error) {
	if depth > MaxDepth {
		return nil, 0, errTooDeepInput
	}
	count, off, err := readCount(b)
	if err != nil {
		return nil, 0, err
	}
	m := make(map[string]any, min(count, preallocLimit))
	prev := ""
	for i := range count {
		k, n, err := readString(b[off:])
		if err != nil {
			return nil, 0, err
		}
		if i > 0 && k <= prev {
			return nil, 0, fmt.Errorf("%w: map keys not in strictly ascending order", ErrMalformed)
		}
		prev = k
		off += n
		v, n, err := decodeValue(b[off:], depth)
		if err != nil {
			return nil, 0, err
		}
		m[k] = v
		off += n
	}
	return m, 1 + off, nil
}

func readLengthPrefixed(b []byte) ([]byte, int, error) {
	l, n, err := ReadUvarint(b)
	if err != nil {
		return nil, 0, err
	}
	if l > uint64(len(b)-n) {
		return nil, 0, fmt.Errorf("%w: length %d exceeds remaining input", ErrMalformed, l)
	}
	end := n + int(l)
	return b[n:end], end, nil
}

func readString(b []byte) (string, int, error) {
	raw, n, err := readLengthPrefixed(b)
	if err != nil {
		return "", 0, err
	}
	if !utf8.Valid(raw) {
		return "", 0, fmt.Errorf("%w: string is not valid UTF-8", ErrMalformed)
	}
	return string(raw), n, nil
}
