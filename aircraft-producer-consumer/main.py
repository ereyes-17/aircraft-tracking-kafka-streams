import argparse
import sys
from pathlib import Path
from confluent_kafka.admin import AdminClient, NewTopic, NewPartitions

AIRCRAFT_TOPIC = "aircraft-tracking"
DESIRED_PARTITIONS = 2

TOPIC_CONFIG = {
    'cleanup.policy': 'compact',
    'retention.ms': '172800000',
    'retention.ms': '86400000'
}


def parse_args():
    parser = argparse.ArgumentParser(
        description="Run either aircraft producer or consumer with configurable rates."
    )
    parser.add_argument(
        "--mode",
        choices=["producer", "consumer"],
        required=True,
        help="Which client to run."
    )
    parser.add_argument(
        "--producer-publish-rate",
        type=float,
        default=1.0,
        help="Messages per second published by producer."
    )
    parser.add_argument(
        "--consumer-read-rate",
        type=float,
        default=1.0,
        help="Messages per second read by consumer."
    )
    parser.add_argument(
        "--consumer-assignment-mode",
        choices=["subscribe", "assign"],
        default="subscribe",
        help="Consumer partition strategy: group subscribe or manual assign."
    )
    parser.add_argument(
        "--consumer-partition",
        type=int,
        default=None,
        help="Partition index to consume when --consumer-assignment-mode=assign."
    )
    args = parser.parse_args()

    if args.producer_publish_rate <= 0:
        parser.error("--producer-publish-rate must be greater than 0")
    if args.consumer_read_rate <= 0:
        parser.error("--consumer-read-rate must be greater than 0")
    if args.consumer_assignment_mode == "assign" and args.consumer_partition is None:
        parser.error("--consumer-partition is required when --consumer-assignment-mode=assign")
    if args.consumer_partition is not None and args.consumer_partition < 0:
        parser.error("--consumer-partition must be greater than or equal to 0")

    return args

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).parent))
    args = parse_args()

    # Create a new admin client
    admin_client = AdminClient({"bootstrap.servers" : "localhost:9092"})
    print("Admin client connected to Kafka.")

    metadata = admin_client.list_topics(timeout=10)
    topic_metadata = metadata.topics.get(AIRCRAFT_TOPIC)

    if topic_metadata is None or topic_metadata.error is not None:
        # Topic does not exist yet, so create it with the desired partition count.
        new_topic = NewTopic(
            topic=AIRCRAFT_TOPIC,
            num_partitions=DESIRED_PARTITIONS,
            replication_factor=1,
            config=TOPIC_CONFIG
        )
        create_futures = admin_client.create_topics([new_topic])
        create_futures[AIRCRAFT_TOPIC].result(10)
        partition_count = DESIRED_PARTITIONS
        print(f"Topic {AIRCRAFT_TOPIC} created with {DESIRED_PARTITIONS} partitions.")
    else:
        current_partitions = len(topic_metadata.partitions)
        if current_partitions < DESIRED_PARTITIONS:
            # Existing topic keeps old partition count unless we explicitly alter it.
            partition_futures = admin_client.create_partitions([
                NewPartitions(AIRCRAFT_TOPIC, DESIRED_PARTITIONS)
            ])
            partition_futures[AIRCRAFT_TOPIC].result(10)
            partition_count = DESIRED_PARTITIONS
            print(
                f"Topic {AIRCRAFT_TOPIC} partitions increased from "
                f"{current_partitions} to {DESIRED_PARTITIONS}."
            )
        else:
            partition_count = current_partitions
            print(
                f"Topic {AIRCRAFT_TOPIC} already has {current_partitions} partitions."
            )

    from producer import Producer
    from consumer import Consumer

    if args.mode == "producer":
        producer = Producer(publish_rate=args.producer_publish_rate)
        producer.test_kafka_connection()
        producer.run()

    if args.mode == "consumer":
        if args.consumer_assignment_mode == "assign" and args.consumer_partition >= partition_count:
            raise ValueError(
                f"Invalid consumer partition {args.consumer_partition}. "
                f"Topic has {partition_count} partitions (0..{partition_count - 1})."
            )

        consumer = Consumer(
            read_rate=args.consumer_read_rate,
            assignment_mode=args.consumer_assignment_mode,
            partition=args.consumer_partition,
        )
        consumer.run()