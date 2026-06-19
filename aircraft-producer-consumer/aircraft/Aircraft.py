class Aircraft:
    def __init__(self, icao24, callsign, origin_country, time_position, last_contact, longitude, latitude, baro_altitude, on_ground, velocity, true_track, vertical_rate):
        self.icao24 = icao24
        self.callsign = callsign
        self.origin_country = origin_country
        self.time_position = time_position
        self.last_contact = last_contact
        self.longitude = longitude
        self.latitude = latitude
        self.baro_altitude = baro_altitude
        self.on_ground = on_ground
        self.velocity = velocity
        self.true_track = true_track
        self.vertical_rate = vertical_rate

    def __str__(self):
        return f"Aircraft(icao24={self.icao24}, callsign={self.callsign}, origin_country={self.origin_country}, time_position={self.time_position}, last_contact={self.last_contact}, longitude={self.longitude}, latitude={self.latitude}, baro_altitude={self.baro_altitude}, on_ground={self.on_ground}, velocity={self.velocity}, true_track={self.true_track}, vertical_rate={self.vertical_rate})"
    
class FighterAircraft(Aircraft):
    def __init__(self, icao24, callsign, origin_country, time_position, last_contact, longitude, latitude, baro_altitude, on_ground, velocity, true_track, vertical_rate, weapon_loadout):
        super().__init__(icao24, callsign, origin_country, time_position, last_contact, longitude, latitude, baro_altitude, on_ground, velocity, true_track, vertical_rate)
        self.weapon_loadout = weapon_loadout

    def __str__(self):
        return f"FighterAircraft(icao24={self.icao24}, callsign={self.callsign}, origin_country={self.origin_country}, time_position={self.time_position}, last_contact={self.last_contact}, longitude={self.longitude}, latitude={self.latitude}, baro_altitude={self.baro_altitude}, on_ground={self.on_ground}, velocity={self.velocity}, true_track={self.true_track}, vertical_rate={self.vertical_rate}, weapon_loadout={self.weapon_loadout})"
    
class BomberAircraft(Aircraft):
    def __init__(self, icao24, callsign, origin_country, time_position, last_contact, longitude, latitude, baro_altitude, on_ground, velocity, true_track, vertical_rate, bomb_loadout):
        super().__init__(icao24, callsign, origin_country, time_position, last_contact, longitude, latitude, baro_altitude, on_ground, velocity, true_track, vertical_rate)
        self.bomb_loadout = bomb_loadout

    def __str__(self):
        return f"BomberAircraft(icao24={self.icao24}, callsign={self.callsign}, origin_country={self.origin_country}, time_position={self.time_position}, last_contact={self.last_contact}, longitude={self.longitude}, latitude={self.latitude}, baro_altitude={self.baro_altitude}, on_ground={self.on_ground}, velocity={self.velocity}, true_track={self.true_track}, vertical_rate={self.vertical_rate}, bomb_loadout={self.bomb_loadout})"
    
class TransportAircraft(Aircraft):
    def __init__(self, icao24, callsign, origin_country, time_position, last_contact, longitude, latitude, baro_altitude, on_ground, velocity, true_track, vertical_rate, cargo_capacity):
        super().__init__(icao24, callsign, origin_country, time_position, last_contact, longitude, latitude, baro_altitude, on_ground, velocity, true_track, vertical_rate)
        self.cargo_capacity = cargo_capacity

    def __str__(self):
        return f"TransportAircraft(icao24={self.icao24}, callsign={self.callsign}, origin_country={self.origin_country}, time_position={self.time_position}, last_contact={self.last_contact}, longitude={self.longitude}, latitude={self.latitude}, baro_altitude={self.baro_altitude}, on_ground={self.on_ground}, velocity={self.velocity}, true_track={self.true_track}, vertical_rate={self.vertical_rate}, cargo_capacity={self.cargo_capacity})"