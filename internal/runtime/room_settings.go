package runtime

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"unicode/utf8"

	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/pkg/wire"
)

// Limits on room and user variables. A change event carries at most a
// whole set, so it fits the smallest frame any client accepts.
const (
	MaxVars        = 32   // variables in one set
	MaxVarNameLen  = 64   // bytes in a variable's name
	MaxVarsBytes   = 2048 // encoded size of one set, and of one change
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

// checkVarsSize checks that vars encodes within MaxVarsBytes.
func checkVarsSize(vars map[string]any) error {
	b, err := wire.Marshal(vars)
	if err != nil {
		return err
	}
	if len(b) > MaxVarsBytes {
		return fmt.Errorf("the variables take %d bytes, over %d", len(b), MaxVarsBytes)
	}
	return nil
}

// parseFilters reads a filter map: variable names and the values they must
// hold, null meaning the variable must not be set.
func parseFilters(v any) (map[string]any, error) {
	if v == nil {
		return nil, nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New(`"filters" is not a map`)
	}
	return m, nil
}

// matches reports whether vars holds every filter's value, of the same
// type, and lacks every variable a null filter names.
func matches(vars, filters map[string]any) bool {
	for name, want := range filters {
		got, ok := vars[name]
		if want == nil {
			if ok {
				return false
			}
			continue
		}
		if !ok || !reflect.DeepEqual(got, want) {
			return false
		}
	}
	return true
}
