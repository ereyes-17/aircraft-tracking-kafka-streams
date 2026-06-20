import sys
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from aircraft import Aircraft, TransportAircraft, FighterAircraft, BomberAircraft
from confluent_kafka import Producer as KafkaProducer, KafkaException
import random, time

CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'aircraft-tracker-producer',
    'acks': 'all',
    'retries': 3,
    'linger.ms': 100,
    'batch.size': 16384,
    'compression.type': 'gzip',
    'enable.idempotence': True
}

AIRCRAFT_TOPIC = "aircraft-tracking"

AIRCRAFT_SPAWN_INTERVAL = 30  # seconds between adding a new aircraft

class Producer:
    def __init__(self, publish_rate: float = 1.0):
        self.producer = KafkaProducer(CONFIG)
        self.publish_rate = publish_rate
        self.publish_interval = 1.0 / publish_rate
        self.tracking_aircraft = self.generate_aircraft_data()
        self.next_index = 0
        self.last_spawn_time = time.time()

    def test_kafka_connection(self):
        try:
            self.producer.list_topics(timeout=10)
            print("PRODUCER: Successfully connected to Kafka cluster.")
        except KafkaException as e:
            print(f"PRODUCER: Failed to connect to Kafka cluster: {e}")
            quit(1)

    def run(self):
        while True:
            now = time.time()
            if now - self.last_spawn_time >= AIRCRAFT_SPAWN_INTERVAL:
                new_aircraft = self.create_random_aircraft()
                self.tracking_aircraft.append(new_aircraft)
                print(f"PRODUCER: Added new aircraft {new_aircraft.icao24} to tracking list ({len(self.tracking_aircraft)} total)")
                self.last_spawn_time = now

            aircraft = self.tracking_aircraft[self.next_index]
            self.next_index = (self.next_index + 1) % len(self.tracking_aircraft)

            # Update one aircraft per publish to honor target message rate.
            if not aircraft.on_ground:
                aircraft.latitude += random.choice([-2.01, 2.01])
                aircraft.longitude += random.choice([-1.01, 1.11])

            aircraft.velocity += random.choice([-10, 10])

            if aircraft.on_ground and int(time.time()) % 15 == 0:
                aircraft.on_ground = False

            self.publish_event(aircraft)
            time.sleep(self.publish_interval)

    def publish_event(self, aircraft: Aircraft):
        try:
            self.producer.produce(AIRCRAFT_TOPIC, key=aircraft.icao24, value=str(aircraft))
            self.producer.flush()
            #print(f"PRODUCER: Published event for aircraft {aircraft.icao24}")
        except KafkaException as e:
            print(f"PRODUCER: Failed to publish event for aircraft {aircraft.icao24}: {e}")
            

    def create_random_aircraft(self) -> Aircraft:
        now = int(time.time())
        fighters = ["AIM-9", "AIM-120", "Meteor"]
        bombers = ["FAB-500", "JDAM", "MK-82"]
        cargo_caps = ["40 tons", "80 tons", "100 tons"]

        aircraft_type = random.choice(["fighter", "bomber", "transport"])
        if aircraft_type == "fighter":
            return FighterAircraft(
                f"ftr{random.randint(100, 999)}",
                f"Fighter{random.randint(1, 99)}",
                random.choice(["USA", "UK", "France"]),
                now, now,
                random.uniform(-170.0, 170.0),
                random.uniform(-80.0, 80.0),
                random.randint(22000, 42000),
                random.choice([True, False]),
                random.randint(350, 750),
                random.randint(0, 359),
                random.randint(-2500, 2500),
                random.choice(fighters),
            )
        elif aircraft_type == "bomber":
            return BomberAircraft(
                f"bmb{random.randint(100, 999)}",
                f"Bomber{random.randint(1, 99)}",
                random.choice(["USA", "Russia", "China"]),
                now, now,
                random.uniform(-170.0, 170.0),
                random.uniform(-80.0, 80.0),
                random.randint(18000, 38000),
                random.choice([True, False]),
                random.randint(280, 620),
                random.randint(0, 359),
                random.randint(-2200, 2200),
                random.choice(bombers),
            )
        else:
            return TransportAircraft(
                f"trn{random.randint(100, 999)}",
                f"Transport{random.randint(1, 99)}",
                random.choice(["USA", "Germany", "Japan", "India"]),
                now, now,
                random.uniform(-170.0, 170.0),
                random.uniform(-80.0, 80.0),
                random.randint(12000, 32000),
                random.choice([True, False]),
                random.randint(220, 520),
                random.randint(0, 359),
                random.randint(-1800, 1800),
                random.choice(cargo_caps),
            )

    def generate_aircraft_data(self) -> list[Aircraft]:
        fleet_size = random.randint(1, 3)
        return [self.create_random_aircraft() for _ in range(fleet_size)]