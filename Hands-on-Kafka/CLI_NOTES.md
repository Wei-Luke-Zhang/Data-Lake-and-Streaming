# Kafka CLI Commands, Observations, and Reflections

## 1. Start and verify the broker

```bash
docker compose up -d --wait
docker compose ps
docker compose exec -T kafka kafka-broker-api-versions \
  --bootstrap-server kafka:29092
```

The health check reached `healthy`, and the broker API command returned broker
ID 1. Kafka is the broker; ZooKeeper stores coordination metadata for this
course image.

## 2. Create and inspect a topic

```bash
docker compose exec -T kafka kafka-topics \
  --bootstrap-server kafka:29092 --create \
  --topic transactions --partitions 3 --replication-factor 1

docker compose exec -T kafka kafka-topics \
  --bootstrap-server kafka:29092 --describe --topic transactions
```

The topic has three partitions, numbered 0, 1, and 2. Replication factor 1 is
appropriate only for a local one-broker exercise. Three partitions allow up to
three active consumers in one group and demonstrate that Kafka has no global
ordering across partitions.

## 3. Produce and consume messages

Interactive producer:

```bash
docker compose exec kafka kafka-console-producer \
  --bootstrap-server kafka:29092 --topic transactions
```

Each entered line becomes one Kafka message. For the recorded run, twelve rows
from the supplied CSV were sent with this non-interactive equivalent:

```bash
tail -n +2 transactions.csv | head -n 12 | \
  docker compose exec -T kafka kafka-console-producer \
  --bootstrap-server kafka:29092 --topic transactions
```

Read retained messages and show their partition and offset:

```bash
docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 --topic transactions --from-beginning \
  --property print.partition=true --property print.offset=true \
  --max-messages 12
```

The recorded run read all twelve messages. Offsets increased independently
inside each partition.

## 4. Offsets and replay

```bash
docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 --topic transactions \
  --group replay-demo --from-beginning --max-messages 12

docker compose exec -T kafka kafka-consumer-groups \
  --bootstrap-server kafka:29092 --describe --group replay-demo
```

The group offsets reached each partition's log end. Restarting `replay-demo`
without resetting offsets returned no old records during the observation
timeout. A new group, `replay-fresh`, read all twelve retained messages from the
beginning. `--from-beginning` only matters when a group has no committed offset;
it does not automatically rewind an existing group.

## 5. Consumer groups

Two console consumers were started with the same `workers` group before twelve
new messages were produced. Both consumers received records because the topic
has three partitions. One consumer owned two partitions and the other owned
one during the stable assignment, so the recorded distribution was 8 and 4.

```bash
docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 --topic transactions --group workers \
  --consumer-property auto.offset.reset=latest \
  --property print.partition=true --property print.offset=true
```

The command was run in two terminals. Test messages used keys selected for all
three partitions; four messages went to each partition. The consumer owning
partitions 0 and 1 received eight, while the consumer owning partition 2
received four. `kafka-consumer-groups --describe --group workers` confirmed
that each partition had one owner during the run and lag reached zero.

Kafka assigns each partition to at most one consumer in a group. Different
groups can independently read the same messages. If a group has more consumers
than partitions, the extra consumers remain idle until an assignment changes.

## Reflection answers

**Why are topics logical streams?** A topic is a named, durable sequence that
producers and consumers use without knowing each other's processes. Physically,
Kafka stores the topic as partition logs distributed across brokers.

**Why does Kafka use partitions?** Partitions split storage and work so Kafka
can scale throughput and consumer parallelism. Ordering is guaranteed only
within an individual partition.

**What is the role of offsets?** An offset identifies a message position inside
one partition. Consumer groups commit offsets so they can resume, replay after
a reset, and report lag relative to the partition's log end.

**Why can only one consumer per group own a partition?** Exclusive ownership
prevents two members of the same group from processing the same partition
simultaneously and preserves its ordered sequence for that group.

**What happens with more consumers than partitions?** Consumers beyond the
partition count have no partition assignment and do no work until a rebalance
makes a partition available.
