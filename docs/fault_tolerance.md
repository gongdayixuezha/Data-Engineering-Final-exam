# Fault Tolerance Test — XICS404 Final Exam

## Test Protocol

1. Start the full Kafka cluster: `docker compose up -d`
2. Wait for all brokers to be healthy (~30 seconds)
3. Create the `sensor-events` topic with RF=3, partitions=3
4. Describe the topic to record initial leader distribution
5. Stop one broker (kafka2)
6. Describe the topic again after leader re-election

---

## Before Broker Failure

Command:
```
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 \
  --describe --topic sensor-events
```

Output (example):
```
Topic: sensor-events  PartitionCount: 3  ReplicationFactor: 3
  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
  Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
```

![Screenshot 1 — kafka-topics --describe before fault test](../outputs/screenshots/screenshot1.png)

Observation: Three partitions with leaders distributed across brokers (1, 2, 3). All three replicas are in-sync (ISR) for each partition.

---

## Stopping Broker kafka2

Command:
```
docker stop kafka2
```

Wait 15 seconds for leader re-election to complete.

---

## After Broker Failure

Command:
```
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 \
  --describe --topic sensor-events
```

Output (expected):
```
Topic: sensor-events  PartitionCount: 3  ReplicationFactor: 3
  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,3
  Partition: 1  Leader: 3  Replicas: 2,3,1  Isr: 3,1
  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1
```

![Screenshot 2 — kafka-topics --describe after stopping kafka2](../outputs/screenshots/screenshot2.png)

Observation:
- Partition 1 was previously led by broker 2. After kafka2 stopped, leader re-election moved the leadership to broker 3.
- ISR for all partitions now shows only [1, 3] since broker 2 is no longer in-sync.
- The cluster remains operational with 2 out of 3 brokers — demonstrating fault tolerance.

## Restarting kafka2

Command:
```
docker start kafka2
```

After 15 seconds, re-describe to confirm kafka2 rejoins the ISR:

```
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 \
  --describe --topic sensor-events
```

![Screenshot 3 — kafka-topics --describe after restarting kafka2](../outputs/screenshots/screenshot3.png)

Expected: ISR shows [1,2,3] for all partitions again — broker 2 has caught up.

---

## Analysis

With `replication-factor=3` and `min.insync.replicas=2`:
- The cluster tolerates the loss of one broker without data loss.
- Producers with `acks=all` continue to receive acknowledgments as long as 2 replicas remain in-sync.
- Leader re-election is automatic (KRaft controller quorum: 2 out of 3 controllers remain).
- Consumer reads are unaffected for partitions whose leaders remain.

## Commands to Reproduce

```bash
# Step 1: Start cluster
docker compose up -d

# Step 2: Create topic
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 \
  --create --topic sensor-events --partitions 3 --replication-factor 3

# Step 3: Describe (before failure)
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 \
  --describe --topic sensor-events

# Step 4: Stop kafka2
docker stop kafka2

# Step 5: Wait and describe (after failure)
sleep 15
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 \
  --describe --topic sensor-events

# Step 6: Restart kafka2
docker start kafka2

# Step 7: Describe (after recovery)
sleep 15
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 \
  --describe --topic sensor-events
```
