CREATE TYPE aircraft_type AS ENUM ('aircraft', 'fighter', 'bomber', 'transport');

CREATE TABLE IF NOT EXISTS aircraft (
    icao24          VARCHAR(16)     PRIMARY KEY,
    callsign        VARCHAR(64)     NOT NULL,
    origin_country  VARCHAR(64)     NOT NULL,
    time_position   BIGINT          NOT NULL,
    last_contact    BIGINT          NOT NULL,
    true_track      INTEGER         NOT NULL,
    type            aircraft_type   NOT NULL DEFAULT 'aircraft',
    -- FighterAircraft
    weapon_loadout  VARCHAR(64),
    -- BomberAircraft
    bomb_loadout    VARCHAR(64),
    -- TransportAircraft
    cargo_capacity  VARCHAR(32),
    CONSTRAINT fighter_requires_weapon_loadout
        CHECK (type != 'fighter' OR weapon_loadout IS NOT NULL),
    CONSTRAINT bomber_requires_bomb_loadout
        CHECK (type != 'bomber' OR bomb_loadout IS NOT NULL),
    CONSTRAINT transport_requires_cargo_capacity
        CHECK (type != 'transport' OR cargo_capacity IS NOT NULL)
);
