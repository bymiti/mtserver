package wire

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"
)

// Type tags. Every encoded value starts with one of these bytes.
const (
	TagNull    byte = 0x00
	TagFalse   byte = 0x01
	TagTrue    byte = 0x02
	TagInt     byte = 0x03 // zigzag varint, signed 64-bit
	TagUint    byte = 0x04 // varint, unsigned 64-bit
	TagFloat32 byte = 0x05 // 4 bytes, IEEE 754, big-endian
	TagFloat64 byte = 0x06 // 8 bytes, IEEE 754, big-endian
	TagString  byte = 0x07 // varint byte length, then UTF-8
	TagBytes   byte = 0x08 // varint byte length, then raw bytes
	TagArray   byte = 0x09 // varint count, then that many values
	TagMap     byte = 0x0A // varint count, then key string and value pairs
)

// MaxDepth is the deepest nesting of arrays and maps the encoder writes and
// the decoder accepts. The top-level container is depth 1.
const MaxDepth = 64

// MaxValues is the most values one encoded value may hold, itself and every
// nested value included; a map entry counts as one value, its key does not.
// It bounds the memory a decoder spends on a single input whatever its size.
const MaxValues = 1 << 16

var (
	// ErrMalformed reports input that is not a valid canonical encoding.
	ErrMalformed = errors.New("wire: malformed input")
	// ErrUnsupportedType reports a Go value the encoder cannot represent.
	ErrUnsupportedType = errors.New("wire: unsupported type")
	// ErrTooDeep reports nesting deeper than MaxDepth. When decoding, it
	// comes wrapped together with ErrMalformed.
	ErrTooDeep = errors.New("wire: nesting too deep")
	// ErrTooManyValues reports a value holding more than MaxValues values.
	// When decoding, it comes wrapped together with ErrMalformed.
	ErrTooManyValues = errors.New("wire: too many values")
)

// Marshal encodes v. See AppendValue for the Go types it accepts.
func Marshal(v any) ([]byte, error) {
	return AppendValue(nil, v)
}

// AppendValue appends the encoding of v to dst.
//
// It accepts nil, bool, every signed and unsigned integer type, float32,
// float64, string, []byte, []any and map[string]any, nested to MaxDepth.
// Signed integers encode as int and unsigned integers as uint. Strings and
// map keys must be valid UTF-8. Map entries are written in ascending byte
// order of their keys, so equal values always encode to equal bytes.
// It refuses a value that holds more than MaxValues values.
func AppendValue(dst []byte, v any) ([]byte, error) {
	e := encoder{left: MaxValues - 1}
	return e.value(dst, v, 0)
}

// encoder carries the value budget shared by one top-level encode.
type encoder struct {
	left int // values still allowed, after the top-level one
}

// charge takes n nested values from the budget.
func (e *encoder) charge(n int) error {
	if n > e.left {
		return ErrTooManyValues
	}
	e.left -= n
	return nil
}

func (e *encoder) value(dst []byte, v any, depth int) ([]byte, error) {
	switch x := v.(type) {
	case nil:
		return append(dst, TagNull), nil
	case bool:
		if x {
			return append(dst, TagTrue), nil
		}
		return append(dst, TagFalse), nil
	case int:
		return appendInt(dst, int64(x)), nil
	case int8:
		return appendInt(dst, int64(x)), nil
	case int16:
		return appendInt(dst, int64(x)), nil
	case int32:
		return appendInt(dst, int64(x)), nil
	case int64:
		return appendInt(dst, x), nil
	case uint:
		return appendUint(dst, uint64(x)), nil
	case uint8:
		return appendUint(dst, uint64(x)), nil
	case uint16:
		return appendUint(dst, uint64(x)), nil
	case uint32:
		return appendUint(dst, uint64(x)), nil
	case uint64:
		return appendUint(dst, x), nil
	case float32:
		b := math.Float32bits(x)
		return append(dst, TagFloat32, byte(b>>24), byte(b>>16), byte(b>>8), byte(b)), nil
	case float64:
		b := math.Float64bits(x)
		return append(dst, TagFloat64,
			byte(b>>56), byte(b>>48), byte(b>>40), byte(b>>32),
			byte(b>>24), byte(b>>16), byte(b>>8), byte(b)), nil
	case string:
		if !utf8.ValidString(x) {
			return dst, fmt.Errorf("%w: string is not valid UTF-8", ErrUnsupportedType)
		}
		dst = AppendUvarint(append(dst, TagString), uint64(len(x)))
		return append(dst, x...), nil
	case []byte:
		dst = AppendUvarint(append(dst, TagBytes), uint64(len(x)))
		return append(dst, x...), nil
	case []any:
		if depth >= MaxDepth {
			return dst, ErrTooDeep
		}
		if err := e.charge(len(x)); err != nil {
			return dst, err
		}
		dst = AppendUvarint(append(dst, TagArray), uint64(len(x)))
		var err error
		for _, el := range x {
			if dst, err = e.value(dst, el, depth+1); err != nil {
				return dst, err
			}
		}
		return dst, nil
	case map[string]any:
		if depth >= MaxDepth {
			return dst, ErrTooDeep
		}
		if err := e.charge(len(x)); err != nil {
			return dst, err
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			if !utf8.ValidString(k) {
				return dst, fmt.Errorf("%w: map key is not valid UTF-8", ErrUnsupportedType)
			}
			keys = append(keys, k)
		}
		slices.SortFunc(keys, strings.Compare)
		dst = AppendUvarint(append(dst, TagMap), uint64(len(x)))
		var err error
		for _, k := range keys {
			dst = AppendUvarint(dst, uint64(len(k)))
			dst = append(dst, k...)
			if dst, err = e.value(dst, x[k], depth+1); err != nil {
				return dst, err
			}
		}
		return dst, nil
	default:
		return dst, fmt.Errorf("%w: %T", ErrUnsupportedType, v)
	}
}

func appendInt(dst []byte, v int64) []byte {
	return AppendUvarint(append(dst, TagInt), zigzag(v))
}

func appendUint(dst []byte, v uint64) []byte {
	return AppendUvarint(append(dst, TagUint), v)
}
