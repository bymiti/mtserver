package protocol

import "fmt"

// fields reads typed entries from a message body map and keeps the first
// error. Keys it is not asked about are ignored, so newer peers can add keys
// without breaking older ones.
type fields struct {
	kind Kind
	m    map[string]any
	err  error
}

func bodyFields(m Message, want ...Kind) *fields {
	f := &fields{kind: m.Kind}
	ok := false
	for _, k := range want {
		ok = ok || m.Kind == k
	}
	if !ok {
		f.err = invalid("got a %s message, want %v", m.Kind, want)
		return f
	}
	body, isMap := m.Body.(map[string]any)
	if !isMap {
		f.err = invalid("%s body is %T, want a map", m.Kind, m.Body)
		return f
	}
	f.m = body
	return f
}

func (f *fields) fail(key, problem string) {
	if f.err == nil {
		f.err = invalid("%s field %q %s", f.kind, key, problem)
	}
}

// get returns the entry for key, or reports it when required and missing.
func (f *fields) get(key string, required bool) (any, bool) {
	if f.err != nil {
		return nil, false
	}
	v, ok := f.m[key]
	if !ok && required {
		f.fail(key, "is missing")
	}
	return v, ok
}

func (f *fields) uint(key string, required bool) uint64 {
	u, _ := f.uintPresent(key, required)
	return u
}

func (f *fields) uintPresent(key string, required bool) (uint64, bool) {
	v, ok := f.get(key, required)
	if !ok {
		return 0, false
	}
	u, isUint := v.(uint64)
	if !isUint {
		f.fail(key, "is not a uint")
		return 0, false
	}
	return u, true
}

// uintIn reads a uint that must lie in lo..hi when present.
func (f *fields) uintIn(key string, required bool, lo, hi uint64) uint64 {
	u, ok := f.uintPresent(key, required)
	if ok && (u < lo || u > hi) {
		f.fail(key, fmt.Sprintf("is %d, outside %d..%d", u, lo, hi))
	}
	return u
}

func (f *fields) str(key string, required bool, maxLen int) string {
	v, ok := f.get(key, required)
	if !ok {
		return ""
	}
	s, isStr := v.(string)
	switch {
	case !isStr:
		f.fail(key, "is not a string")
	case len(s) > maxLen:
		f.fail(key, fmt.Sprintf("is longer than %d bytes", maxLen))
	case required && s == "":
		f.fail(key, "is empty")
	}
	return s
}

func (f *fields) bytes(key string, required bool, minLen, maxLen int) []byte {
	v, ok := f.get(key, required)
	if !ok {
		return nil
	}
	b, isBytes := v.([]byte)
	switch {
	case !isBytes:
		f.fail(key, "is not bytes")
	case len(b) < minLen || len(b) > maxLen:
		f.fail(key, fmt.Sprintf("is %d bytes, want %d..%d", len(b), minLen, maxLen))
	}
	return b
}

func (f *fields) boolean(key string) bool {
	v, ok := f.get(key, false)
	if !ok {
		return false
	}
	b, isBool := v.(bool)
	if !isBool {
		f.fail(key, "is not a bool")
	}
	return b
}

func (f *fields) versions(key string) []uint64 {
	v, ok := f.get(key, true)
	if !ok {
		return nil
	}
	list, isList := v.([]any)
	if !isList || len(list) == 0 || len(list) > MaxOfferedVersions {
		f.fail(key, fmt.Sprintf("must be a list of 1 to %d versions", MaxOfferedVersions))
		return nil
	}
	out := make([]uint64, len(list))
	for i, e := range list {
		u, isUint := e.(uint64)
		if !isUint || u == 0 {
			f.fail(key, "holds a version that is not a uint of at least 1")
			return nil
		}
		out[i] = u
	}
	return out
}
