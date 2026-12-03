package testclient

import (
	"context"
	"fmt"

	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
)

// Server is the target of requests to the server itself.
var Server = protocol.Target{}

// Game returns the target of the game with the given ID.
func Game(id uint64) protocol.Target { return protocol.Target{Type: protocol.TargetGame, ID: id} }

// Room returns the target of the room with the given ID.
func Room(id uint64) protocol.Target { return protocol.Target{Type: protocol.TargetRoom, ID: id} }

// Do sends a request and returns the body of its reply. An error answer
// comes back as a *ServerError.
func (c *Client) Do(ctx context.Context, target protocol.Target, name string, body any) (any, error) {
	m, err := c.Call(ctx, target, name, body)
	if err != nil {
		return nil, err
	}
	if m.Kind == protocol.KindError {
		eb, err := protocol.ParseError(m)
		if err != nil {
			return nil, err
		}
		return nil, &ServerError{eb}
	}
	return m.Body, nil
}

// RoomSettings are the core's settings of a room the client creates.
type RoomSettings struct {
	Capacity uint64         // most players; 0 means no limit
	Password string         // empty means none
	Vars     map[string]any // the room's first variables
}

// createBody returns the room.create body for options and s. Settings
// need map options, which carry them under "room".
func createBody(options map[string]any, s *RoomSettings) any {
	if s == nil {
		if options == nil {
			return nil
		}
		return options
	}
	body := make(map[string]any, len(options)+1)
	for k, v := range options {
		body[k] = v
	}
	settings := map[string]any{}
	if s.Capacity > 0 {
		settings["capacity"] = s.Capacity
	}
	if s.Password != "" {
		settings["password"] = s.Password
	}
	if s.Vars != nil {
		settings["vars"] = s.Vars
	}
	body["room"] = settings
	return body
}

// CreateRoom creates a room of game with options for the game and, when
// s is not nil, the core's settings. It returns the room ID and the game's
// answer to the creator's join.
func (c *Client) CreateRoom(ctx context.Context, game uint64, options map[string]any, s *RoomSettings) (uint64, any, error) {
	body, err := c.Do(ctx, Game(game), contract.ClientCreateRoom, createBody(options, s))
	if err != nil {
		return 0, nil, err
	}
	return roomAnswer(body)
}

func roomAnswer(body any) (uint64, any, error) {
	m, _ := body.(map[string]any)
	id, _ := m["room"].(uint64)
	if id == 0 {
		return 0, nil, fmt.Errorf("testclient: no room ID in %v", body)
	}
	return id, m["joined"], nil
}

// JoinRoom joins a room, with password when it has one, and returns the
// game's answer.
func (c *Client) JoinRoom(ctx context.Context, room uint64, password string) (any, error) {
	var body any
	if password != "" {
		body = map[string]any{"password": password}
	}
	return c.Do(ctx, Room(room), contract.ClientJoinRoom, body)
}

// LeaveRoom leaves a room.
func (c *Client) LeaveRoom(ctx context.Context, room uint64) error {
	_, err := c.Do(ctx, Room(room), contract.ClientLeaveRoom, nil)
	return err
}

// ListQuery picks the rooms a room list returns.
type ListQuery struct {
	Filters map[string]any // variables the rooms must hold
	After   uint64         // only rooms with a higher ID
	Limit   uint64         // most rooms; 0 means the server's default
}

// ListRooms lists the rooms of game that q picks.
func (c *Client) ListRooms(ctx context.Context, game uint64, q ListQuery) ([]map[string]any, error) {
	body := map[string]any{}
	if q.Filters != nil {
		body["filters"] = q.Filters
	}
	if q.After > 0 {
		body["after"] = q.After
	}
	if q.Limit > 0 {
		body["limit"] = q.Limit
	}
	reply, err := c.Do(ctx, Game(game), contract.ClientListRooms, body)
	if err != nil {
		return nil, err
	}
	m, _ := reply.(map[string]any)
	list, ok := m["rooms"].([]any)
	if !ok {
		return nil, fmt.Errorf("testclient: no room list in %v", reply)
	}
	rooms := make([]map[string]any, len(list))
	for i, r := range list {
		rooms[i], _ = r.(map[string]any)
	}
	return rooms, nil
}

// QuickJoin joins an open room of game whose variables match filters. When
// none does and create is not nil, it creates one from create, a room.create
// body; use CreateBody to build one with settings. It returns the room ID
// and the game's answer to the join.
func (c *Client) QuickJoin(ctx context.Context, game uint64, filters map[string]any, create any) (uint64, any, error) {
	body := map[string]any{}
	if filters != nil {
		body["filters"] = filters
	}
	if create != nil {
		body["create"] = create
	}
	reply, err := c.Do(ctx, Game(game), contract.ClientQuickJoin, body)
	if err != nil {
		return 0, nil, err
	}
	return roomAnswer(reply)
}

// CreateBody returns a room.create body with options and settings s, for
// QuickJoin. Both may be nil; the body is then an empty map.
func CreateBody(options map[string]any, s *RoomSettings) any {
	if b := createBody(options, s); b != nil {
		return b
	}
	return map[string]any{}
}

// RoomInfo describes a room the client is in.
func (c *Client) RoomInfo(ctx context.Context, room uint64) (map[string]any, error) {
	body, err := c.Do(ctx, Room(room), contract.ClientRoomInfo, nil)
	m, _ := body.(map[string]any)
	return m, err
}

// SetRoomVars changes a room's variables; a nil value deletes one.
func (c *Client) SetRoomVars(ctx context.Context, room uint64, vars map[string]any) error {
	_, err := c.Do(ctx, Room(room), contract.ClientSetRoomVars, map[string]any{"vars": vars})
	return err
}

// SetRoomSettings changes a room's capacity, password or both; a nil
// pointer leaves that setting as it is.
func (c *Client) SetRoomSettings(ctx context.Context, room uint64, capacity *uint64, password *string) error {
	body := map[string]any{}
	if capacity != nil {
		body["capacity"] = *capacity
	}
	if password != nil {
		body["password"] = *password
	}
	_, err := c.Do(ctx, Room(room), contract.ClientRoomSettings, body)
	return err
}

// SayInRoom sends body to every player of a room, the client included.
func (c *Client) SayInRoom(ctx context.Context, room uint64, body any) error {
	_, err := c.Do(ctx, Room(room), contract.ClientRoomMessage, body)
	return err
}

// SetUserVars changes the client's user variables; a nil value deletes
// one.
func (c *Client) SetUserVars(ctx context.Context, vars map[string]any) error {
	_, err := c.Do(ctx, Server, contract.ClientSetUserVars, map[string]any{"vars": vars})
	return err
}

// SendPrivate sends body to the player of session to alone.
func (c *Client) SendPrivate(ctx context.Context, to string, body any) error {
	_, err := c.Do(ctx, Server, contract.ClientUserMessage, map[string]any{"to": to, "body": body})
	return err
}

// AdminLogin makes the session an admin with token.
func (c *Client) AdminLogin(ctx context.Context, token string) error {
	_, err := c.Do(ctx, Server, contract.ClientAdminLogin, map[string]any{"token": token})
	return err
}

// AdminBroadcast sends body to every client session and returns how many
// it reached.
func (c *Client) AdminBroadcast(ctx context.Context, body any) (uint64, error) {
	reply, err := c.Do(ctx, Server, contract.ClientAdminBroadcast, map[string]any{"body": body})
	if err != nil {
		return 0, err
	}
	sent, _ := contract.ReadArgs(reply).OptUint("sent")
	return sent, nil
}
