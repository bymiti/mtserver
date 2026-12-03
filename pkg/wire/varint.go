package wire

import (
	"encoding/binary"
	"fmt"
)

// AppendUvarint appends v as a minimal unsigned LEB128 varint, the integer
// form used throughout the encoding.
func AppendUvarint(dst []byte, v uint64) []byte {
	return binary.AppendUvarint(dst, v)
}

// ReadUvarint reads one minimal unsigned varint from the start of b and
// returns it with the number of bytes it used. Truncated, overlong and
// non-minimal varints wrap ErrMalformed.
func ReadUvarint(b []byte) (uint64, int, error) {
	v, n := binary.Uvarint(b)
	switch {
	case n == 0:
		return 0, 0, fmt.Errorf("%w: truncated varint", ErrMalformed)
	case n < 0:
		return 0, 0, fmt.Errorf("%w: varint overflows 64 bits", ErrMalformed)
	case n > 1 && b[n-1] == 0:
		return 0, 0, fmt.Errorf("%w: varint is not minimal", ErrMalformed)
	}
	return v, n, nil
}

// zigzag maps signed integers to unsigned ones so small magnitudes stay short.
func zigzag(v int64) uint64 { return uint64(v<<1) ^ uint64(v>>63) }

func unzigzag(u uint64) int64 { return int64(u>>1) ^ -int64(u&1) }
