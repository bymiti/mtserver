package sdk

import "math"

// The encoding has a signed and an unsigned integer type and two float
// types, and a client may use any of them for the same number: JavaScript,
// for one, sends 3.0 as an integer. These helpers read a number from a
// message body, options or a stored value: Int and Uint an integer of either
// integer type, but no float, and Float a number of any type.

// Int returns v as an int64 when it is an integer, of either type, that
// fits one.
func Int(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case uint64:
		if n <= math.MaxInt64 {
			return int64(n), true
		}
	}
	return 0, false
}

// Uint returns v as a uint64 when it is an integer, of either type, that is
// not negative.
func Uint(v any) (uint64, bool) {
	switch n := v.(type) {
	case uint64:
		return n, true
	case int64:
		if n >= 0 {
			return uint64(n), true
		}
	}
	return 0, false
}

// Float returns v as a float64 when it is a number of any type other than
// NaN. An integer beyond 2^53 is rounded to the nearest float64. Infinities
// pass, so a game that needs a bounded number still checks its range.
func Float(v any) (float64, bool) {
	var f float64
	switch n := v.(type) {
	case float64:
		f = n
	case float32:
		f = float64(n)
	case int64:
		f = float64(n)
	case uint64:
		f = float64(n)
	default:
		return 0, false
	}
	if math.IsNaN(f) {
		return 0, false
	}
	return f, true
}
