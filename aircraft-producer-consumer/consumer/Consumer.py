from confluent_kafka import Consumer as KafkaConsumer, KafkaError, TopicPartition
import re
import sys
import time
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from aircraft import Aircraft, TransportAircraft, FighterAircraft, BomberAircraft
from consumer.LoadEngine import LoadEngine

CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'aircraft-tracker-consumer',
    'group.id': 'aircraft-tracker-modules',
    'auto.offset.reset': 'earliest'
}

AIRCRAFT_TOPIC = "aircraft-tracking"

def parse_aircraft(value: str) -> Aircraft:
    match = re.match(r'^(\w+)\((.+)\)$', value, re.DOTALL)
    if not match:
        raise ValueError(f"CONSUMER: Cannot parse aircraft string: {value}")

    class_name = match.group(1)
    inner = match.group(2)

    # Split on ", " only when followed by a word= to handle values with spaces (e.g. "100 tons")
    pairs = re.split(r',\s+(?=\w+=)', inner)
    fields = {}
    for pair in pairs:
        k, _, v = pair.partition('=')
        fields[k.strip()] = v.strip()

    def coerce(v):
        if v == 'True': return True
        if v == 'False': return False
        try: return int(v)
        except ValueError: pass
        try: return float(v)
        except ValueError: pass
        return v

    fields = {k: coerce(v) for k, v in fields.items()}
    base = [fields[f] for f in ('icao24', 'callsign', 'origin_country', 'time_position',
                                 'last_contact', 'longitude', 'latitude', 'baro_altitude',
                                 'on_ground', 'velocity', 'true_track', 'vertical_rate')]

    if class_name == 'FighterAircraft':
        return FighterAircraft(*base, fields['weapon_loadout'])
    elif class_name == 'BomberAircraft':
        return BomberAircraft(*base, fields['bomb_loadout'])
    elif class_name == 'TransportAircraft':
        return TransportAircraft(*base, fields['cargo_capacity'])
    else:
        return Aircraft(*base)


class Consumer:
    def __init__(self, read_rate: float = 1.0, assignment_mode: str = "subscribe", partition: int | None = None):
        self.consumer = KafkaConsumer(CONFIG)
        self.read_interval = 1.0 / read_rate
        self.load_engine = LoadEngine()

        if assignment_mode == "assign":
            if partition is None:
                raise ValueError("CONSUMER: partition is required when assignment_mode is 'assign'.")
            self.consumer.assign([TopicPartition(AIRCRAFT_TOPIC, partition)])
            print(f"CONSUMER: Manually assigned to {AIRCRAFT_TOPIC} partition {partition}")
        else:
            self.consumer.subscribe([AIRCRAFT_TOPIC], on_assign=(lambda consumer, partitions: print("assigned")))
            print(f"CONSUMER: Successfully subscribed to {AIRCRAFT_TOPIC}")

    def run(self):
        while True:
            event = self.consumer.poll(0.1)
            if event is None:
                continue
            if event.error():
                if event.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"CONSUMER: Error: {event.error()}")
                    break
            else:
                key = event.key().decode('utf-8') if event.key() else None
                value = event.value().decode('utf-8') if event.value() else None
                aircraft = parse_aircraft(value)
                try:
                    self.load_engine.upsert_aircraft(aircraft)
                except Exception as e:
                    print(f"CONSUMER: Postgres upsert failed for {aircraft.icao24}: {e}")
                try:
                    self.load_engine.store_location(aircraft)
                except Exception as e:
                    print(f"CONSUMER: MongoDB insert failed for {aircraft.icao24}: {e}")
                #print(f"CONSUMER: Received event: {aircraft}")
                time.sleep(self.read_interval)
