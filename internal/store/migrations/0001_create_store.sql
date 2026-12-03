-- Values games save under their own namespace, wire-encoded.
CREATE TABLE game_values (
    game       text        NOT NULL,
    key        text        NOT NULL,
    value      bytea       NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (game, key)
);

-- Player records, shared by every game.
CREATE TABLE players (
    id         text        PRIMARY KEY,
    name       text        NOT NULL,
    data       bytea       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- Results of finished matches; result is wire-encoded.
CREATE TABLE match_results (
    id       bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    game     text        NOT NULL,
    room     bigint      NOT NULL,
    players  text[]      NOT NULL,
    result   bytea       NOT NULL,
    ended_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX match_results_game_ended_at ON match_results (game, ended_at);
