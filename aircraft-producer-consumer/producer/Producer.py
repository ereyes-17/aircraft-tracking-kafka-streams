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

class Producer:
    def __init__(self):
        self.producer = KafkaProducer(CONFIG)
        self.tracking_aircraft = self.generate_aircraft_data()

    def test_kafka_connection(self):
        try:
            self.producer.list_topics(timeout=10)
            print("PRODUCER: Successfully connected to Kafka cluster.")
        except KafkaException as e:
            print(f"PRODUCER: Failed to connect to Kafka cluster: {e}")
            quit(1)

    def run(self):
        while True:
            # update lat and long with random values to simulate movement
            for aircraft in self.tracking_aircraft:
                if not aircraft.on_ground:
                    aircraft.latitude += random.choice([-2.01, 2.01])
                    aircraft.longitude += random.choice([-1.01, 1.11])

                aircraft.velocity += random.choice([-10, 10])

                #print("PRODUCER: Updated Aircraft Data:", aircraft)

            time.sleep(5)  # simulate delay between updates

            for aircraft in self.tracking_aircraft:
                self.publish_event(aircraft)

            # check if at least 15 seconds to simulate the aircaft taking off
            if int(time.time()) % 15 == 0:
                for aircraft in self.tracking_aircraft:
                    if aircraft.on_ground:
                        aircraft.on_ground = False
                        #print(f"PRODUCER: Aircraft {aircraft.icao24} has taken off.")
                        self.publish_event(aircraft)

    def publish_event(self, aircraft: Aircraft):
        try:
            self.producer.produce(AIRCRAFT_TOPIC, key=aircraft.icao24, value=str(aircraft))
            self.producer.flush()
            #print(f"PRODUCER: Published event for aircraft {aircraft.icao24}")
        except KafkaException as e:
            print(f"PRODUCER: Failed to publish event for aircraft {aircraft.icao24}: {e}")
            

    def generate_aircraft_data(self) -> list[Aircraft]:
        # This is just a placeholder for generating aircraft data
        return [
            FighterAircraft("abc123", "Fighter1", "USA", 1620000000, 1620000000, -122.4194, 37.7749, 30000, random.choice([True, False]), 500, 90, 0, "AIM-120"),
            BomberAircraft("def456", "Bomber1", "Russia", 1620000000, 1620000000, 37.6173, 55.7558, 35000, random.choice([True, False]), 400, 180, -500, "FAB-500"),
            TransportAircraft("ghi789", "Transport1", "China", 1620000000, 1620000000, 116.4074, 39.9042, 20000, random.choice([True, False]), 300, 270, -1000, "100 tons")
        ]