package contract

import (
	"fmt"
	"math"
)

// Args reads the keys of a map body. The first problem found is kept in
// Err, and later reads return zero values, so a caller reads every key and
// checks Err once.
type Args struct {
	m   map[string]any
	Err error
}

// ReadArgs returns an Args over body, which must be a map; null counts as
// an empty map.
func ReadArgs(body any) *Args {
	if body == nil {
		return &Args{m: map[string]any{}}
	}
	m, ok := body.(map[string]any)
	if !ok {
		return &Args{Err: fmt.Errorf("the body is %T, not a map", body)}
	}
	return &Args{m: m}
}

func (a *Args) fail(key, problem string) {
	if a.Err == nil {
		a.Err = fmt.Errorf("%q %s", key, problem)
	}
}

// Any returns the value under key, or nil when it is missing.
func (a *Args) Any(key string) any {
	if a.Err != nil {
		return nil
	}
	return a.m[key]
}

// Str returns the string under key, which must be present.
func (a *Args) Str(key string) string {
	s, ok := a.OptStr(key)
	if !ok {
		a.fail(key, "is missing")
	}
	return s
}

// OptStr returns the string under key and whether it is present.
func (a *Args) OptStr(key string) (string, bool) {
	if a.Err != nil {
		return "", false
	}
	v, ok := a.m[key]
	if !ok {
		return "", false
	}
	s, ok := v.(string)
	if !ok {
		a.fail(key, "is not a string")
	}
	return s, ok
}

// OptBool returns the boolean under key; a missing key is false.
func (a *Args) OptBool(key string) bool {
	if a.Err != nil {
		return false
	}
	v, ok := a.m[key]
	if !ok {
		return false
	}
	b, ok := v.(bool)
	if !ok {
		a.fail(key, "is not a boolean")
	}
	return b
}

// Uint returns the non-negative integer under key, which must be present.
// It accepts the wire's uint and int types.
func (a *Args) Uint(key string) uint64 {
	n, ok := a.OptUint(key)
	if !ok && a.Err == nil {
		a.fail(key, "is missing")
	}
	return n
}

// OptUint returns the non-negative integer under key and whether it is
// present.
func (a *Args) OptUint(key string) (uint64, bool) {
	if a.Err != nil {
		return 0, false
	}
	v, ok := a.m[key]
	if !ok {
		return 0, false
	}
	switch n := v.(type) {
	case uint64:
		return n, true
	case int64:
		if n >= 0 {
			return uint64(n), true
		}
	}
	a.fail(key, "is not a non-negative integer")
	return 0, false
}

// Int returns the integer under key, which must be present and fit an
// int64. It accepts the wire's uint and int types.
func (a *Args) Int(key string) int64 {
	if a.Err != nil {
		return 0
	}
	switch n := a.m[key].(type) {
	case int64:
		return n
	case uint64:
		if n <= math.MaxInt64 {
			return int64(n)
		}
	case nil:
		a.fail(key, "is missing")
		return 0
	}
	a.fail(key, "is not an integer")
	return 0
}

// Strings returns the array of strings under key; a missing key is an
// empty list.
func (a *Args) Strings(key string) []string {
	if a.Err != nil {
		return nil
	}
	v, ok := a.m[key]
	if !ok {
		return nil
	}
	arr, ok := v.([]any)
	if !ok {
		a.fail(key, "is not an array")
		return nil
	}
	out := make([]string, len(arr))
	for i, x := range arr {
		s, ok := x.(string)
		if !ok {
			a.fail(key, "holds a value that is not a string")
			return nil
		}
		out[i] = s
	}
	return out
}

// StringsValue returns ss as an array value.
func StringsValue(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}
