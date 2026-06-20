# Aircraft Tracking — Kafka Streams

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-latest-231F20?logo=apachekafka&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

> Simulates real-time aircraft telemetry streaming through Apache Kafka. A producer publishes randomized aircraft state updates; a consumer reads and parses them. Producer and consumer rates are independently configurable, making it easy to observe and experiment with Kafka lag.

---

## Table of Contents

- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Kafka — Docker Compose](#kafka--docker-compose)
- [Producer](#producer)
- [Consumer](#consumer)
- [Running Both](#running-both)
- [Bonus: Lag, Monitoring & Horizontal Scaling](#bonus-lag-monitoring--horizontal-scaling)
- [Datastream Module — PyFlink Word Count](#datastream-module--pyflink-word-count)
- [Troubleshooting](#troubleshooting)

---

## Project Structure

```text
aircraft-tracking-kafka-streams/
├── docker-compose.yml
├── README.md
├── aircraft-producer-consumer/
│   ├── main.py              # Entrypoint — CLI args, topic setup, client launch
│   ├── aircraft/            # Domain models (Aircraft, Fighter, Bomber, Transport)
│   ├── producer/            # Kafka producer logic
│   └── consumer/            # Kafka consumer + message parser
└── datastream-producer-consumer/
    ├── main.py              # Entrypoint — high-throughput word stream + PyFlink consumer
    └── jars/                # flink-sql-connector-kafka JAR (required at runtime)
```

---

## Prerequisites

| Requirement | Version |
|---|---|
| Docker + Docker Compose | Any recent version |
| Python | 3.10+ |
| confluent-kafka | Latest |
| apache-flink | 2.2+ (datastream module only) |

```bash
pip install confluent-kafka apache-flink
```

---

## Quick Start

```bash
# 1. Start Kafka
docker compose up -d

# 2. Terminal A — start producer
python aircraft-producer-consumer/main.py --mode producer --producer-publish-rate 20

# 3. Terminal B — start consumer
python aircraft-producer-consumer/main.py --mode consumer --consumer-read-rate 10
```

---

## Kafka — Docker Compose

The `docker-compose.yml` runs a single-node KRaft-mode Kafka broker (no ZooKeeper).

| Command | Description |
|---|---|
| `docker compose up -d` | Start Kafka in the background |
| `docker compose ps` | Check container status |
| `docker compose logs -f kafka` | Stream Kafka logs |
| `docker compose down` | Stop Kafka |
| `docker compose down -v` | Stop Kafka and wipe persisted data |

> **Note:** On first run, `main.py` automatically creates the `aircraft-tracking` topic with 2 partitions. If the topic already exists with fewer partitions, it will be increased automatically.

---

## Producer

Started via `main.py --mode producer`.

**How it works:**

- Connects to Kafka at `localhost:9092`
- Publishes messages to topic `aircraft-tracking`
- Generates a randomized fleet of 1–3 aircraft (fighter, bomber, transport) at startup
- Publishes one aircraft update per tick in round-robin order
- Uses `key=aircraft.icao24` — Kafka hashes the key to determine the target partition, so the same aircraft always lands on the same partition

**CLI flags:**

| Flag | Type | Default | Description |
|---|---|---|---|
| `--mode producer` | — | required | Selects producer mode |
| `--producer-publish-rate` | float | `1.0` | Messages per second to publish |

**Example:**

```bash
python aircraft-producer-consumer/main.py \
  --mode producer \
  --producer-publish-rate 20
```

---

## Consumer

Started via `main.py --mode consumer`.

**How it works:**

- Connects to Kafka at `localhost:9092`
- Subscribes to (or manually assigns) topic `aircraft-tracking`
- Parses serialized aircraft state back into domain objects
- Throttles consumption to a configurable rate
- Supports two partition assignment strategies (see below)

**CLI flags:**

| Flag | Type | Default | Description |
|---|---|---|---|
| `--mode consumer` | — | required | Selects consumer mode |
| `--consumer-read-rate` | float | `1.0` | Messages per second to consume |
| `--consumer-assignment-mode` | `subscribe` \| `assign` | `subscribe` | Partition strategy |
| `--consumer-partition` | int | — | Required when `--consumer-assignment-mode assign` |

**Assignment modes:**

| Mode | Behavior |
|---|---|
| `subscribe` | Kafka group coordinator assigns partitions; rebalancing is automatic |
| `assign` | Consumer is pinned to a specific partition index; no group coordination |

**Example — group-managed:**

```bash
python aircraft-producer-consumer/main.py \
  --mode consumer \
  --consumer-read-rate 30 \
  --consumer-assignment-mode subscribe
```

**Example — manual partition assignment:**

```bash
python aircraft-producer-consumer/main.py \
  --mode consumer \
  --consumer-read-rate 30 \
  --consumer-assignment-mode assign \
  --consumer-partition 0
```

---

## Running Both

Use separate terminals for producer and consumer. They cannot be started together from a single `main.py` call by design.

```bash
# Terminal 1 — Kafka
docker compose up -d

# Terminal 2 — Producer (fast)
python aircraft-producer-consumer/main.py \
  --mode producer \
  --producer-publish-rate 25

# Terminal 3 — Consumer (slow, to simulate lag)
python aircraft-producer-consumer/main.py \
  --mode consumer \
  --consumer-read-rate 5 \
  --consumer-assignment-mode subscribe
```

> When producer rate exceeds consumer rate, lag accumulates. Increase `--consumer-read-rate` or add more consumers (up to the partition count) to reduce it.

---

## Bonus: Lag, Monitoring & Horizontal Scaling

### What Is Consumer Lag?

Lag is the gap between how many messages have been written to a partition and how many a consumer group has committed as processed.

```
lag = log_end_offset − current_offset
```

| Term | Meaning |
|---|---|
| `LOG-END-OFFSET` | Latest offset written to the partition |
| `CURRENT-OFFSET` | Last offset the consumer group committed |
| `LAG` | Unprocessed messages remaining |

Lag grows when the producer is faster than the consumer. It shrinks when the consumer catches up.

---

### View Lag from Inside the Kafka Container

```bash
# Open a shell inside the Kafka container
docker compose exec kafka bash

# Navigate to the Kafka bin directory
cd /opt/kafka/bin

# Show consumer group lag per partition
./kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group aircraft-tracker-modules \
  --describe

# Describe topic partitions
./kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic aircraft-tracking
```

**Example output:**

```text
GROUP                    TOPIC             PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
aircraft-tracker-modules aircraft-tracking 0          1800            5400            3600
aircraft-tracker-modules aircraft-tracking 1          420             430             10
```

---

### Simulate Horizontal Scaling with Partition Assignment

The topic has 2 partitions, so at most 2 consumers can work in parallel. Pin one consumer to each partition to maximize throughput.

```bash
# Terminal A — consume partition 0
python aircraft-producer-consumer/main.py \
  --mode consumer \
  --consumer-read-rate 40 \
  --consumer-assignment-mode assign \
  --consumer-partition 0

# Terminal B — consume partition 1
python aircraft-producer-consumer/main.py \
  --mode consumer \
  --consumer-read-rate 40 \
  --consumer-assignment-mode assign \
  --consumer-partition 1
```

**What to observe:**

- Each terminal drains its own partition independently
- Lag per partition decreases as long as combined consumer rate > producer rate
- `kafka-consumer-groups --describe` will show advancing offsets but no active members — this is expected in `assign` mode since consumers bypass group coordination

> **Adding more consumers than partitions has no effect.** Extra consumers in the same group will sit idle because there are no partitions left to assign them.

---

### Simulate Automatic Group Rebalancing

Run multiple consumers in `subscribe` mode under the same group id:

```bash
# Start 2+ consumers in separate terminals
python aircraft-producer-consumer/main.py \
  --mode consumer \
  --consumer-read-rate 40 \
  --consumer-assignment-mode subscribe
```

Kafka will rebalance partition ownership automatically whenever a consumer joins or leaves the group. In `subscribe` mode, consumers appear as active members in `kafka-consumer-groups --describe`.

---

## Datastream Module — PyFlink Word Count

The `datastream-producer-consumer/` module is a separate experiment that demonstrates high-throughput stream processing using **Apache Flink (PyFlink)** instead of a plain Kafka consumer.

**What it does:**

- **Producer** — publishes random words from a fixed word list to the `datastream` topic as fast as possible (no rate limiting)
- **Consumer** — a PyFlink `StreamExecutionEnvironment` job that reads words from Kafka and produces a **running word count** using `flat_map → map → keyBy → reduce`

**How it differs from the aircraft consumer:**

| | `aircraft-producer-consumer` | `datastream-producer-consumer` |
|---|---|---|
| Consumer type | Plain `confluent_kafka` | PyFlink `KafkaSource` |
| Scaling | One process per partition | One process, `--parallelism N` |
| Offset management | Kafka consumer group protocol | Flink internal (commits on checkpoint) |
| Processing | Raw message passthrough | Stateful stream transformation |

---

### Setup — Kafka Connector JAR

PyFlink requires a Java Kafka connector JAR at runtime. Download it once:

```bash
mkdir -p datastream-producer-consumer/jars
curl -fL "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/flink-sql-connector-kafka-5.0.0-2.2.jar" \
  -o datastream-producer-consumer/jars/flink-sql-connector-kafka.jar
```

> The JAR version must match your PyFlink version. For PyFlink 2.2.x use `5.0.0-2.2`.

---

### Running the Producer

Publishes random words to `datastream` topic continuously with no delay:

```bash
python datastream-producer-consumer/main.py --produce
```

**Producer behaviour:**
- Uses `lz4` compression and `linger.ms=0` for maximum throughput
- Polls every message to prevent local queue overflow
- Prints a counter every 10,000 messages sent

---

### Running the Consumer

Starts a Flink streaming job that reads from the `datastream` topic and prints a running word count:

```bash
python datastream-producer-consumer/main.py --consume
```

**CLI flags:**

| Flag | Type | Default | Description |
|---|---|---|---|
| `--consume` | — | required | Starts Flink consumer job |
| `--parallelism` | int | `1` | Flink task parallelism (one partition per task) |

**Example output:**

```text
(kafka,142)
(stream,138)
(alpha,129)
(lag,131)
```

Each line is a running total — the count updates as more messages arrive.

---

### Horizontal Scaling with Parallelism

Flink's scaling model is fundamentally different from plain Kafka consumers. Instead of running multiple separate processes, you increase `--parallelism` within a single process. Flink spins up internal parallel tasks and assigns one Kafka partition to each.

```
--parallelism 4 → one Flink job with 4 parallel task chains:

KafkaSource[0] → flat_map → map → keyBy → reduce → print
KafkaSource[1] → flat_map → map → keyBy → reduce → print
KafkaSource[2] → flat_map → map → keyBy → reduce → print
KafkaSource[3] → flat_map → map → keyBy → reduce → print
```

The topic is automatically created or expanded to match `--parallelism` partitions:

```bash
# Scale to 4 parallel tasks across 4 partitions
python datastream-producer-consumer/main.py --consume --parallelism 4
```

> You never need to run multiple consumer instances. Scaling is a single argument.

**Scaling rules:**

| Scenario | Result |
|---|---|
| `--parallelism` < partition count | Some partitions share a task |
| `--parallelism` = partition count | One task per partition (optimal) |
| `--parallelism` > partition count | Topic expands to match |

---

### Viewing Lag for the Datastream Consumer

The Flink consumer uses group id `datastream-group`. Flink commits offsets to Kafka on each checkpoint (every 5 seconds), making lag visible:

```bash
docker compose exec kafka bash
cd /opt/kafka/bin

./kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group datastream-group \
  --describe
```

> `Consumer group has no active members` is expected — Flink uses `assign()` internally rather than `subscribe()`, so it bypasses Kafka's group membership protocol. Offsets are still committed and lag is still tracked.

---

## Troubleshooting

| Symptom | Likely Cause | Fix |
|---|---|---|
| Lag keeps growing | Producer rate > consumer rate | Increase `--consumer-read-rate` or add a second consumer |
| Only one partition has traffic | Producer keys hash mostly to one partition | Restart producer; randomized keys may redistribute |
| Topic has wrong partition count | Pre-existing topic from old run | Rerun `main.py` — it auto-increases partition count |
| Consumer shows no active members | Using `assign` mode | Expected; offsets are still tracked. Use `subscribe` to see active members |
| Need a clean slate | Stale topic data on volume | Run `docker compose down -v` then `docker compose up -d` |