import threading
import sys
from pathlib import Path

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).parent))
    from producer import Producer
    from consumer import Consumer

    producer = Producer()
    producer.test_kafka_connection()
    # run in a separate thread to allow for graceful shutdown
    producer_thread = threading.Thread(target=producer.run)
    producer_thread.start()

    consumer = Consumer()
    consumer_thread = threading.Thread(target=consumer.run)
    consumer_thread.start()