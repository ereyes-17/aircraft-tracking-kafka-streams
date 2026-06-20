import argparse
import random
import string
import sys
import time
from pathlib import Path
from confluent_kafka import Producer as KafkaProducer, Consumer as KafkaConsumer, KafkaException, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic, NewPartitions
from pyflink.common import WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "datastream"

WORD_LIST = [
    "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel",
    "india", "juliet", "kilo", "lima", "mike", "november", "oscar", "papa",
    "quebec", "romeo", "sierra", "tango", "uniform", "victor", "whiskey",
    "xray", "yankee", "zulu", "kafka", "stream", "partition", "offset",
    "broker", "topic", "producer", "consumer", "message", "event", "lag",
]

KAFKA_CONFIG = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "datastream-consumer",
        "group.id": "datastream-group",
        "auto.offset.reset": "earliest",
}

TOPIC_CONFIG = {
    'cleanup.policy': 'compact',
    'retention.ms': '172800000',
    'retention.ms': '86400000'
}


def random_word() -> str:
    return random.choice(WORD_LIST)


def random_key() -> str:
    return "".join(random.choices(string.ascii_lowercase, k=4))


# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------

def run_producer() -> None:
    config = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "datastream-producer",
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 0,
        "batch.size": 65536,
    }

    producer = KafkaProducer(config)

    try:
        producer.list_topics(timeout=10)
    except KafkaException as e:
        print(f"PRODUCER: Failed to connect to Kafka: {e}", file=sys.stderr)
        sys.exit(1)

    print(f"PRODUCER: Connected. Publishing to '{TOPIC}' with no delay...")

    sent = 0
    while True:
        word = random_word()
        key = random_key()
        producer.produce(TOPIC, key=key, value=word)
        sent += 1

        # Poll to serve delivery callbacks and avoid local queue overflow.
        producer.poll(0)

        if sent % 10_000 == 0:
            producer.flush()
            print(f"PRODUCER: {sent:,} messages sent")

        time.sleep(0.01)


# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------
def split(word):
    yield from word.split()

def run_consumer(parallelism: int = 1) -> None:

    env = StreamExecutionEnvironment.get_execution_environment()

    # Load the Kafka connector JAR so KafkaSource Java class is resolvable.
    jar_path = Path(__file__).parent / "jars" / "flink-sql-connector-kafka.jar"
    env.add_jars(f"file://{jar_path.resolve()}")

    # Commit offsets back to Kafka on each checkpoint so consumer group lag
    # is visible via kafka-consumer-groups.sh.
    env.enable_checkpointing(5000)

    # Each parallel task is assigned one Kafka partition.
    env.set_parallelism(parallelism)

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(BOOTSTRAP_SERVERS)
        .set_topics(TOPIC)
        .set_group_id(KAFKA_CONFIG["group.id"])
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # create the datastream
    ds = env.from_source(kafka_source, WatermarkStrategy.no_watermarks(), "Kafka Source")

    # this is not code executed now, it will be executed later by the executioner
    ds = (
        ds.flat_map(split)
        .map(lambda i: (i, 1), output_type=Types.TUPLE([Types.STRING(), Types.INT()]))
        .key_by(lambda i: i[0])
        .reduce(lambda i, j: (i[0], i[1] + j[1]))
    )
    ds.print()

    env.execute()


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Datastream Kafka producer/consumer."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--produce",
        action="store_true",
        help="Continuously publish random words to Kafka with no delay.",
    )
    group.add_argument(
        "--consume",
        action="store_true",
        help="Spin up a consumer to read from the datastream topic.",
    )
    parser.add_argument(
        "--parallelism",
        type=int,
        default=1,
        help="Number of parallel Flink tasks (one Kafka partition per task). Only used with --consume.",
    )
    args = parser.parse_args()

    if args.parallelism < 1:
        parser.error("--parallelism must be at least 1")

    return args


if __name__ == "__main__":
    args = parse_args()

    admin_client = AdminClient(KAFKA_CONFIG)
    print("Admin client connect to Kafka.")

    metadata = admin_client.list_topics(timeout=10)
    topic_metadata = metadata.topics.get(TOPIC)

    desired_partitions = args.parallelism if args.consume else 1

    if topic_metadata is None or topic_metadata.error is not None:
        new_topic = NewTopic(
            topic=TOPIC,
            num_partitions=desired_partitions,
            replication_factor=1,
            config=TOPIC_CONFIG
        )
        create_futures = admin_client.create_topics([new_topic])
        create_futures[TOPIC].result(10)
        print(f"Topic {TOPIC} created with {desired_partitions} partition(s).")
    else:
        current = len(topic_metadata.partitions)
        if current < desired_partitions:
            futures = admin_client.create_partitions(
                [NewPartitions(TOPIC, desired_partitions)]
            )
            futures[TOPIC].result(10)
            print(f"Topic {TOPIC} partitions increased from {current} to {desired_partitions}.")
        else:
            print(f"Topic {TOPIC} exists with {current} partition(s).")

    if args.produce:
        run_producer()
    elif args.consume:
        run_consumer(parallelism=args.parallelism)
