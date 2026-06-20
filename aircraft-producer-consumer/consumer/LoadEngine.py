import sys
import time
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

import psycopg2
from pymongo import MongoClient

from aircraft import Aircraft, FighterAircraft, BomberAircraft, TransportAircraft

POSTGRES_CONFIG = {
    'host': 'localhost',
    'port': 54321,
    'dbname': 'aircraft_tracking',
    'user': 'aircraft',
    'password': 'aircraft',
}

MONGO_URI = 'mongodb://localhost:27017'
MONGO_DB = 'aircraft_tracking'
MONGO_LOCATION_COLLECTION = 'aircraft_locations'


def _aircraft_type_label(aircraft: Aircraft) -> str:
    if isinstance(aircraft, FighterAircraft):
        return 'fighter'
    elif isinstance(aircraft, BomberAircraft):
        return 'bomber'
    elif isinstance(aircraft, TransportAircraft):
        return 'transport'
    return 'aircraft'


class LoadEngine:
    def __init__(self):
        self.pg_conn = psycopg2.connect(**POSTGRES_CONFIG)
        self.pg_conn.autocommit = False

        self.mongo_client = MongoClient(MONGO_URI)
        self.mongo_locations = self.mongo_client[MONGO_DB][MONGO_LOCATION_COLLECTION]

        print("LOAD ENGINE: Connected to Postgres and MongoDB.")

    # ------------------------------------------------------------------
    # Postgres — aircraft identity / metadata
    # ------------------------------------------------------------------

    def upsert_aircraft(self, aircraft: Aircraft):
        """Insert or update the aircraft record in Postgres."""
        aircraft_type = _aircraft_type_label(aircraft)
        weapon_loadout = aircraft.weapon_loadout if isinstance(aircraft, FighterAircraft) else None
        bomb_loadout   = aircraft.bomb_loadout   if isinstance(aircraft, BomberAircraft)  else None
        cargo_capacity = aircraft.cargo_capacity if isinstance(aircraft, TransportAircraft) else None

        sql = """
            INSERT INTO aircraft (
                icao24, callsign, origin_country, time_position, last_contact,
                true_track, type,
                weapon_loadout, bomb_loadout, cargo_capacity
            ) VALUES (
                %s, %s, %s, %s, %s,
                %s, %s::aircraft_type,
                %s, %s, %s
            )
            ON CONFLICT (icao24) DO UPDATE SET
                callsign        = EXCLUDED.callsign,
                origin_country  = EXCLUDED.origin_country,
                time_position   = EXCLUDED.time_position,
                last_contact    = EXCLUDED.last_contact,
                true_track      = EXCLUDED.true_track,
                type            = EXCLUDED.type,
                weapon_loadout  = EXCLUDED.weapon_loadout,
                bomb_loadout    = EXCLUDED.bomb_loadout,
                cargo_capacity  = EXCLUDED.cargo_capacity
        """
        values = (
            aircraft.icao24, aircraft.callsign, aircraft.origin_country,
            aircraft.time_position, aircraft.last_contact,
            aircraft.true_track, aircraft_type,
            weapon_loadout, bomb_loadout, cargo_capacity,
        )

        with self.pg_conn.cursor() as cur:
            cur.execute(sql, values)
        self.pg_conn.commit()

    # ------------------------------------------------------------------
    # MongoDB — aircraft location history
    # ------------------------------------------------------------------

    def store_location(self, aircraft: Aircraft):
        """Append a location snapshot for the aircraft to MongoDB."""
        doc = {
            'icao24':       aircraft.icao24,
            'timestamp':    int(time.time()),
            'latitude':     aircraft.latitude,
            'longitude':    aircraft.longitude,
            'baro_altitude': aircraft.baro_altitude,
            'on_ground':    aircraft.on_ground,
            'velocity':     aircraft.velocity,
            'true_track':   aircraft.true_track,
            'vertical_rate': aircraft.vertical_rate,
        }
        self.mongo_locations.insert_one(doc)

    # ------------------------------------------------------------------

    def close(self):
        self.pg_conn.close()
        self.mongo_client.close()
        print("LOAD ENGINE: Connections closed.")
