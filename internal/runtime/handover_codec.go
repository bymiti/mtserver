package runtime

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/pkg/wire"
)

// handoverFormat is the format of a Handover's value. A core refuses a
// format it does not know.
//
// A core sees this number only once the old core has frozen, which is too
// late to refuse without disturbing clients. The only check made before
// that is the format byte cmd/mtserver sends first on the handover socket,
// so a change here must also raise that byte. The same holds for the
// gateway's stateVersion, the format of saved sessions, and for
// contract.Version, which decides whether the next core can talk to the
// game processes that keep running.
const handoverFormat = 2

// One encoded value holds at most wire.MaxValues values, nested at most
// wire.MaxDepth deep, and a handover holds what every client and room added
// up to. So each list that grows with them, and each value a client or a
// game chose, travels as bytes holding an encoding of its own, where both
// limits start again: whatever the core accepted while it ran still fits.

// PackRecords joins records into one byte string: for each its length, as
// a uvarint, and then its bytes.
func PackRecords(records [][]byte) []byte {
	size := 0
	for _, r := range records {
		size += len(r) + 5
	}
	out := make([]byte, 0, size)
	for _, r := range records {
		out = wire.AppendUvarint(out, uint64(len(r)))
		out = append(out, r...)
	}
	return out
}

// UnpackRecords splits what PackRecords joined. The records share b.
func UnpackRecords(b []byte) ([][]byte, error) {
	var out [][]byte
	for len(b) > 0 {
		n, used, err := wire.ReadUvarint(b)
		if err != nil {
			return nil, fmt.Errorf("record %d: %w", len(out), err)
		}
		b = b[used:]
		if n > uint64(len(b)) {
			return nil, fmt.Errorf("record %d: %d bytes, with %d left", len(out), n, len(b))
		}
		out = append(out, b[:n:n])
		b = b[n:]
	}
	return out, nil
}

// packStrings packs one record per string.
func packStrings(ss []string) []byte {
	records := make([][]byte, len(ss))
	for i, s := range ss {
		records[i] = []byte(s)
	}
	return PackRecords(records)
}

// packValues packs one record per item, holding the encoding of the value
// that value makes of it.
func packValues[T any](items []T, value func(T) any) ([]byte, error) {
	records := make([][]byte, len(items))
	for i, item := range items {
		b, err := wire.Marshal(value(item))
		if err != nil {
			return nil, err
		}
		records[i] = b
	}
	return PackRecords(records), nil
}

// readBytes reads key as bytes, which must be present.
func readBytes(a *contract.Args, key string) []byte {
	v := a.Any(key)
	if a.Err != nil {
		return nil
	}
	b, ok := v.([]byte)
	if !ok {
		a.Err = fmt.Errorf("%q is not bytes", key)
	}
	return b
}

// readRecords reads key as packed records.
func readRecords(a *contract.Args, key string) [][]byte {
	b := readBytes(a, key)
	if a.Err != nil {
		return nil
	}
	records, err := UnpackRecords(b)
	if err != nil {
		a.Err = fmt.Errorf("%q: %w", key, err)
	}
	return records
}

// readStrings reads key as packed strings.
func readStrings(a *contract.Args, key string) []string {
	var out []string
	for _, r := range readRecords(a, key) {
		out = append(out, string(r))
	}
	return out
}

// readValues reads key as packed encodings.
func readValues(a *contract.Args, key string) []any {
	var out []any
	for _, r := range readRecords(a, key) {
		v, err := wire.Unmarshal(r)
		if err != nil {
			a.Err = fmt.Errorf("%q: %w", key, err)
			return nil
		}
		out = append(out, v)
	}
	return out
}

// readVars reads the variable set under the key vars; a missing key is an
// unset one.
func readVars(a *contract.Args) map[string]any {
	if a.Any("vars") == nil {
		return nil
	}
	b := readBytes(a, "vars")
	if a.Err != nil {
		return nil
	}
	v, err := wire.Unmarshal(b)
	if err != nil {
		a.Err = fmt.Errorf("%q: %w", "vars", err)
		return nil
	}
	vars, ok := v.(map[string]any)
	if !ok {
		a.Err = errors.New(`"vars" does not hold a map`)
	}
	return vars
}

// Value encodes h in the binary encoding's values. A room that does not
// encode is handed over as lost, so the next core tells its players that
// it closed, and a user that does not encode is left out: neither may keep
// everything else from being handed over.
func (h *Handover) Value() any {
	log := h.log
	if log == nil {
		log = slog.Default()
	}
	games := make([]any, 0, len(h.games))
	for _, gs := range h.games {
		games = append(games, gs.value(log.With("game", gs.name)))
	}
	users := make([][]byte, 0, len(h.users))
	for _, id := range slices.Sorted(maps.Keys(h.users)) {
		b, err := h.users[id].marshal(id)
		if err != nil {
			log.Error("user variables do not encode; the session loses them in the handover", "session", id, "err", err)
			continue
		}
		users = append(users, b)
	}
	return map[string]any{"format": uint64(handoverFormat), "games": games, "users": PackRecords(users)}
}

func (u *user) marshal(session string) ([]byte, error) {
	m := map[string]any{"session": session, "admin": u.admin}
	if u.vars != nil {
		b, err := wire.Marshal(u.vars)
		if err != nil {
			return nil, err
		}
		m["vars"] = b
	}
	return wire.Marshal(m)
}

func (gs gameState) value(log *slog.Logger) map[string]any {
	versions := make([]any, 0, len(gs.versions))
	for _, vs := range gs.versions {
		versions = append(versions, map[string]any{
			"n": vs.n, "socket": vs.spec.Socket, "command": vs.spec.Command, "args": contract.StringsValue(vs.spec.Args),
			"env": contract.StringsValue(vs.spec.Env), "wasm": vs.spec.WASM, "pid": uint64(vs.pid), "draining": vs.draining,
		})
	}
	rooms := make([][]byte, 0, len(gs.rooms))
	lost := slices.Clone(gs.lost)
	for _, st := range gs.rooms {
		b, err := st.marshal()
		if err != nil {
			log.Error("room does not encode; it is lost in the handover", "room", st.id, "err", err)
			lost = append(lost, lostRoom{id: st.id, members: st.members})
			continue
		}
		rooms = append(rooms, b)
	}
	lostRecords := make([][]byte, len(lost))
	for i, l := range lost {
		// The ID and then the members, which are packed already.
		lostRecords[i] = append(wire.AppendUvarint(nil, l.id), packStrings(l.members)...)
	}
	return map[string]any{
		"id": gs.id, "name": gs.name, "current": gs.current, "last": gs.lastN,
		"versions": versions, "rooms": PackRecords(rooms), "lost": PackRecords(lostRecords),
	}
}

func (st roomState) marshal() ([]byte, error) {
	timers, err := packValues(st.timers, func(t timerState) any {
		return map[string]any{"id": t.id, "name": t.name, "remains_ms": uint64(t.remains.Milliseconds())}
	})
	if err != nil {
		return nil, fmt.Errorf("a timer: %w", err)
	}
	waiting, err := packValues(st.waiting, func(m any) any { return m })
	if err != nil {
		return nil, fmt.Errorf("a waiting message: %w", err)
	}
	m := map[string]any{
		"id": st.id, "version": st.version, "members": packStrings(st.members),
		"capacity": st.settings.capacity, "password": st.settings.password,
		"timers": timers, "last_timer": st.lastTimer, "ticks": st.ticks, "waiting": waiting,
	}
	if st.settings.vars != nil {
		if m["vars"], err = wire.Marshal(st.settings.vars); err != nil {
			return nil, fmt.Errorf("the variables: %w", err)
		}
	}
	return wire.Marshal(m)
}

// HandoverFromValue decodes a handover that Value encoded.
func HandoverFromValue(v any) (*Handover, error) {
	a := contract.ReadArgs(v)
	if format := a.Uint("format"); a.Err == nil && format != handoverFormat {
		return nil, fmt.Errorf("runtime: handover format %d, want %d", format, handoverFormat)
	}
	games, users := list(a, "games"), readValues(a, "users")
	if a.Err != nil {
		return nil, fmt.Errorf("runtime: handover: %w", a.Err)
	}
	h := &Handover{users: make(map[string]*user)}
	for _, uv := range users {
		u := contract.ReadArgs(uv)
		id, admin, vars := u.Str("session"), u.OptBool("admin"), readVars(u)
		if u.Err != nil {
			return nil, fmt.Errorf("runtime: handover user: %w", u.Err)
		}
		h.users[id] = &user{vars: vars, admin: admin}
	}
	for _, gv := range games {
		gs, err := gameStateFrom(gv)
		if err != nil {
			return nil, err
		}
		h.games = append(h.games, gs)
	}
	return h, nil
}

// list reads key as an array.
func list(a *contract.Args, key string) []any {
	v := a.Any(key)
	if a.Err != nil {
		return nil
	}
	l, ok := v.([]any)
	if !ok {
		a.Err = fmt.Errorf("%q is not an array", key)
	}
	return l
}

func gameStateFrom(v any) (gameState, error) {
	a := contract.ReadArgs(v)
	gs := gameState{id: a.Uint("id"), name: a.Str("name"), current: a.Uint("current"), lastN: a.Uint("last")}
	versions, rooms, lost := list(a, "versions"), readValues(a, "rooms"), readRecords(a, "lost")
	if a.Err != nil {
		return gs, fmt.Errorf("runtime: handover game: %w", a.Err)
	}
	for _, vv := range versions {
		b := contract.ReadArgs(vv)
		vs := versionState{n: b.Uint("n"), pid: int(b.Uint("pid")), draining: b.OptBool("draining")}
		vs.spec = Spec{ID: gs.id, Name: gs.name, Socket: b.Str("socket"), Command: b.Str("command"),
			Args: b.Strings("args"), Env: b.Strings("env"), WASM: b.Str("wasm")}
		if b.Err != nil {
			return gs, fmt.Errorf("runtime: handover version: %w", b.Err)
		}
		gs.versions = append(gs.versions, vs)
	}
	for _, rv := range rooms {
		st, err := roomStateFrom(rv)
		if err != nil {
			return gs, err
		}
		gs.rooms = append(gs.rooms, st)
	}
	for _, r := range lost {
		l, err := lostRoomFrom(r)
		if err != nil {
			return gs, fmt.Errorf("runtime: handover lost room: %w", err)
		}
		gs.lost = append(gs.lost, l)
	}
	return gs, nil
}

func roomStateFrom(v any) (roomState, error) {
	a := contract.ReadArgs(v)
	st := roomState{id: a.Uint("id"), version: a.Uint("version"), members: readStrings(a, "members"),
		lastTimer: a.Uint("last_timer"), ticks: a.Uint("ticks"), waiting: readValues(a, "waiting")}
	st.settings = roomSettings{capacity: a.Uint("capacity"), password: a.Str("password"), vars: readVars(a)}
	timers := readValues(a, "timers")
	if a.Err != nil {
		return st, fmt.Errorf("runtime: handover room: %w", a.Err)
	}
	for _, tv := range timers {
		t := contract.ReadArgs(tv)
		ts := timerState{id: t.Uint("id"), name: t.Str("name"), remains: time.Duration(t.Uint("remains_ms")) * time.Millisecond}
		if t.Err != nil {
			return st, fmt.Errorf("runtime: handover timer: %w", t.Err)
		}
		st.timers = append(st.timers, ts)
	}
	return st, nil
}

func lostRoomFrom(b []byte) (lostRoom, error) {
	id, used, err := wire.ReadUvarint(b)
	if err != nil {
		return lostRoom{}, err
	}
	members, err := UnpackRecords(b[used:])
	if err != nil {
		return lostRoom{}, err
	}
	l := lostRoom{id: id}
	for _, m := range members {
		l.members = append(l.members, string(m))
	}
	return l, nil
}
