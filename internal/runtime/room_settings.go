package runtime

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"unicode/utf8"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/pkg/wire"
)

// Limits on room and user variables. A change event carries at most a
// whole set, so it fits the smallest frame any client accepts. The limits on
// nesting and values keep a full page of a room list, which holds the sets
// of MaxListLimit rooms, far below what one encoded value may hold.
const (
	MaxVars        = 32   // variables in one set
	MaxVarNameLen  = 64   // bytes in a variable's name
	MaxVarsBytes   = 2048 // encoded size of one set, and of one change
	MaxVarsDepth   = 8    // nesting of one set, which is itself level 1
	MaxVarsValues  = 128  // values in one set, itself and all nested ones included
	MaxPasswordLen = 255  // bytes in a room password
)

// settingsKey is the key of a room.create body that holds the room's
// settings rather than the game's options.
const settingsKey = "room"

// roomSettings are the core's settings of a room.
type roomSettings struct {
	capacity uint64         // most players at once; 0 means no limit
	password string         // needed to join; empty means none
	vars     map[string]any // room variables
}

// parseCreate splits a room.create body into the options the game gets
// and the room's settings. Only a map body can carry settings, under
// settingsKey; the rest of the map is the options.
func parseCreate(body any) (options any, s roomSettings, err error) {
	m, ok := body.(map[string]any)
	if !ok {
		return body, s, nil
	}
	raw, ok := m[settingsKey]
	if !ok {
		return body, s, nil
	}
	rest := maps.Clone(m)
	delete(rest, settingsKey)
	if raw == nil {
		return rest, s, nil
	}
	sm, ok := raw.(map[string]any)
	if !ok {
		return nil, s, fmt.Errorf("%q is not a map", settingsKey)
	}
	if s, err = parseSettings(sm); err != nil {
		return nil, s, err
	}
	return rest, s, nil
}

// parseSettings reads the capacity, password and variables of a new room.
func parseSettings(m map[string]any) (roomSettings, error) {
	var s roomSettings
	a := contract.ReadArgs(m)
	capacity, hasCapacity := a.OptUint("capacity")
	password, _ := a.OptStr("password")
	vars := a.Any("vars")
	switch {
	case a.Err != nil:
		return s, a.Err
	case hasCapacity && capacity == 0:
		return s, errors.New(`"capacity" is 0`)
	}
	if err := checkPassword(password); err != nil {
		return s, err
	}
	s.capacity, s.password = capacity, password
	if vars != nil {
		v, _, err := applyVars(nil, vars)
		if err != nil {
			return s, err
		}
		s.vars = v
	}
	return s, nil
}

func checkPassword(p string) error {
	if len(p) > MaxPasswordLen {
		return fmt.Errorf(`"password" is longer than %d bytes`, MaxPasswordLen)
	}
	return nil
}

// applyVars applies change, a map in which a null value deletes a
// variable, to the set cur, which it leaves untouched. It returns the new
// set, nil when empty, and the change as a map.
func applyVars(cur map[string]any, change any) (map[string]any, map[string]any, error) {
	cm, ok := change.(map[string]any)
	if !ok {
		return nil, nil, errors.New(`"vars" is not a map`)
	}
	if err := checkVarsSize(cm); err != nil {
		return nil, nil, fmt.Errorf("the change: %w", err)
	}
	next := maps.Clone(cur)
	if next == nil {
		next = make(map[string]any, len(cm))
	}
	for name, v := range cm {
		if name == "" || len(name) > MaxVarNameLen || !utf8.ValidString(name) {
			return nil, nil, fmt.Errorf("variable name %q is empty or longer than %d bytes", name, MaxVarNameLen)
		}
		if v == nil {
			delete(next, name)
		} else {
			next[name] = v
		}
	}
	if len(next) > MaxVars {
		return nil, nil, fmt.Errorf("more than %d variables", MaxVars)
	}
	if err := checkVarsSize(next); err != nil {
		return nil, nil, err
	}
	if len(next) == 0 {
		next = nil
	}
	return next, cm, nil
}

// checkVarsSize checks that vars encodes within MaxVarsBytes and keeps to
// MaxVarsDepth and MaxVarsValues.
func checkVarsSize(vars map[string]any) error {
	b, err := wire.Marshal(vars)
	if err != nil {
		return err
	}
	if len(b) > MaxVarsBytes {
		return fmt.Errorf("the variables take %d bytes, over %d", len(b), MaxVarsBytes)
	}
	if d := depthOf(vars); d > MaxVarsDepth {
		return fmt.Errorf("the variables nest %d levels deep, over %d", d, MaxVarsDepth)
	}
	if n := countValues(vars); n > MaxVarsValues {
		return fmt.Errorf("the variables hold %d values, over %d", n, MaxVarsValues)
	}
	return nil
}

// depthOf returns how deep v nests, as wire's encoder counts it against
// wire.MaxDepth: an array or map is one level deeper than what it holds,
// and any other value is level 0.
func depthOf(v any) int {
	deepest := 0
	switch x := v.(type) {
	case []any:
		for _, el := range x {
			deepest = max(deepest, depthOf(el))
		}
	case map[string]any:
		for _, el := range x {
			deepest = max(deepest, depthOf(el))
		}
	default:
		return 0
	}
	return deepest + 1
}

// parseFilters reads a filter map: variable names and the values they must
// hold, null meaning the variable must not be set. It has the limits of a
// variable set, as every room of the game is compared with it.
func parseFilters(v any) (map[string]any, error) {
	if v == nil {
		return nil, nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New(`"filters" is not a map`)
	}
	if len(m) > MaxVars {
		return nil, fmt.Errorf(`"filters" names more than %d variables`, MaxVars)
	}
	if err := checkVarsSize(m); err != nil {
		return nil, fmt.Errorf(`"filters": %w`, err)
	}
	return m, nil
}

// matches reports whether vars holds a value equal to every filter's, as
// equalValues compares them, and lacks every variable a null filter names.
func matches(vars, filters map[string]any) bool {
	for name, want := range filters {
		got, ok := vars[name]
		if want == nil {
			if ok {
				return false
			}
			continue
		}
		if !ok || !equalValues(got, want) {
			return false
		}
	}
	return true
}

// equalValues reports whether two decoded values are equal. An int and a
// uint of the same value are equal, at any depth, as many languages have
// one integer type for both. Any other two values of different types
// differ, an integer and a float included.
func equalValues(a, b any) bool {
	switch x := a.(type) {
	case int64:
		if y, ok := b.(uint64); ok {
			return x >= 0 && uint64(x) == y
		}
	case uint64:
		if y, ok := b.(int64); ok {
			return y >= 0 && x == uint64(y)
		}
	case []byte:
		y, ok := b.([]byte)
		return ok && bytes.Equal(x, y)
	case []any:
		y, ok := b.([]any)
		return ok && slices.EqualFunc(x, y, equalValues)
	case map[string]any:
		y, ok := b.(map[string]any)
		return ok && maps.EqualFunc(x, y, equalValues)
	}
	return a == b
}
