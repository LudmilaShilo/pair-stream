# PairStream — Architecture

## Problem Statement

Scale the following solution from a bounded array to an **infinite stream**:

```typescript
function findPair(arr: number[], target: number): number[] {
  const targetComplement: Record<number, number> = {};
  for (let i = 0; i < arr.length; i++) {
    const complement = target - arr[i];
    if (targetComplement[complement]) {
      return [targetComplement[complement], i];
    }
    targetComplement[arr[i]] = i;
  }
  return [];
}
```

The core problem with an infinite stream: `targetComplement` (our hash map) grows forever and will eventually exhaust all available memory.

---

## Solution Overview

### 1. Time Window (Bounding the Search Space)

In an infinite stream, searching for a pair among numbers that arrived infinitely long ago is meaningless. We define a **time window T** and only look for pairs within that window (e.g., last 24 hours or last 5 years).

This bounds the memory footprint and gives pairs a natural expiration.

---

### 2. Horizontal Scaling via Consistent Hashing

When the stream throughput exceeds a single server's capacity, we distribute it across multiple instances.

For `findPair` to work correctly, a number `X` and its complement `target - X` **must land on the same instance**.

**Routing key:**

```
hash("min(x, target-x):max(x, target-x)")
```

This key is symmetric — both `X` and `target - X` produce the same hash — so they are always routed to the same instance via **Consistent Hashing**.

Example (`target = 100`):

- Number `30` → complement is `70` → key: `hash("30:70")`
- Number `70` → complement is `30` → key: `hash("30:70")`

Both land on the same instance, which can then run `findPair` locally.

---

### 3. Bloom Filter Cascade (Lookup Optimization)

To avoid expensive DynamoDB lookups on every element, we place a **Bloom Filter cascade** between Redis and DynamoDB.

**How it works:**

When element `{ X, id }` arrives:

1. Ask the Bloom Filter: _"Have you seen `complement` before?"_
2. If **NO** — skip DynamoDB entirely; write `X: id` to DynamoDB and add `X` to the filter.
3. If **YES** — there is a chance the complement exists; proceed to DynamoDB lookup.

**Cascade structure:**

- The filter is split into **time-segmented windows**, each covering a sub-interval of T
- Windows **partially overlap** to avoid gaps at boundaries
- An old window is evicted once T has elapsed since it was opened

**Storage:** Bloom Filters are stored in **Redis (RedisBloom)**, not in instance memory. This solves the cold-start problem — on instance restart, the filter remains in Redis and the instance simply reconnects.

---

### 4. Multi-Level Storage

- **Redis** — last ~1 hour; fast access for recent pairs
- **DynamoDB** — full window T; long-term complement lookup

Both layers use **TTL** for automatic expiration of stale records.

**Placement order:** Redis → Bloom Filter → DynamoDB

This order provides two key advantages:

- **Race condition prevention:** The Redis atomic lookup+write is implemented via **Redis Lua script** (`find; if absent, set`).
- **Bloom Filter stays lean:** Recent pairs are resolved in Redis and never reach the filter or DynamoDB.

**Known failure mode — lost writes:**

If a Redis write succeeds but DynamoDB is down:

- Data survives in Redis until TTL expires
- After TTL — data is permanently gone
- The Bloom Filter already contains the element → **permanent false positive**

**Mitigation — Dead Letter Queue (DLQ) pattern:**

1. DynamoDB writes use **retry with exponential backoff** (3–5 attempts)
2. On all retries exhausted, the event is pushed to a queue (e.g., **AWS SQS**)
3. A separate **DLQ consumer** replays writes once DynamoDB recovers

Since Redis TTL is 1 hour, the DLQ consumer has a window of time to write to DynamoDB before the Redis record expires.

**Redis availability — HA via Sentinel or Cluster:**

Redis itself must not be a single point of failure. Two standard options:

- **Redis Sentinel** — 1 master + N replicas + 3 Sentinel processes that monitor and trigger automatic failover in seconds. Replicas carry both cache data and Bloom Filter state, so the new master is immediately consistent after promotion.
- **Redis Cluster** — data sharded across nodes, each with replicas. Aligns naturally with the consistent-hashing routing already used for workers.
- **AWS ElastiCache** — managed option; handles replication and failover automatically.

**Handling the Redis failover window (~10–30 s):**

When Redis becomes unavailable, workers pause Kafka consumption (stop polling, do not commit offsets). Kafka retains messages in partitions (default retention: 7 days). Once Redis recovers, workers resume from the last committed offset — no data loss, no DLQ needed for this failure mode.

---

### 5. Request Flow

```
Incoming stream element { X, id }
         │
         ▼
┌─────────────────────┐
│        Kafka        │  Routes via hash("min(x,target-x):max(x,target-x)")
│   (consumer group)  │  using Consistent Hashing
└──────────┬──────────┘
           │
     ┌─────┴──────┬─────────────┐
     ▼            ▼             ▼
┌─────────┐  ┌─────────┐  ┌─────────┐
│Worker 1 │  │Worker 2 │  │Worker N │   ← N replicas; Kafka rebalances
│part.0,1 │  │part.2,3 │  │part.4,5 │     partitions on worker failure
└────┬────┘  └────┬────┘  └────┬────┘
     └────────────┴─────────────┘
                  │
                  ▼ (same logic per worker)
┌─────────────────────────────────────────────────────────────┐
│                    Worker (Node.js)                          │
│                                                             │
│  1. Compute complement = target - X                         │
│                                                             │
│  2. Atomic Lua in Redis: GET complement                     │
│     ├── FOUND   → return pair (stored_id, current_id) ✓    │
│     └── NOT FOUND → SET X: id  (TTL = 1h, atomic)          │
│                                                             │
│  3. Query RedisBloom cascade (current + archive windows):   │
│     "Have we seen complement before?"                       │
│                                                             │
│     ├── NO (definitely absent)                              │
│     │    ├── Add X to current Bloom Filter                  │
│     │    └── Write X: id to DynamoDB (TTL = T)             │
│     │                                                       │
│     └── YES (possibly present)                              │
│          └── Lookup complement in DynamoDB                  │
│               ├── FOUND   → return pair ✓                   │
│               └── NOT FOUND (false positive)                │
│                    └── Write X: id to DynamoDB (TTL = T)   │
│                                                             │
│  4. Commit Kafka offset once processing is resolved:
     ├── DynamoDB write ✓  → commit
     └── DynamoDB write ✗  → DLQ push ✓ → commit            │
└─────────────────────────────────────────────────────────────┘
```

---

## Scaling Strategy

Since Redis is shared across all workers and the Lua script is atomic — any worker can find a complement written by any other worker. This means partitions can be increased safely at runtime without risking missed pairs.

**Kafka partitions can only be increased, never decreased.** Worker count is the primary scaling lever in both directions:

```
Load increases:  add partitions → add workers
Load decreases:  remove workers → Kafka redistributes their partitions automatically
```

Example:

```
Start:         10 partitions × 1 worker each
Load grows  →  add partitions to 20 → add workers to 20
Load drops  →  remove 10 workers → each remaining worker handles 2 partitions
```

---

## Design Considerations

### Which pairs to return

The original implementation silently overwrites duplicates:

```typescript
targetComplement[arr[i]] = i; // each new entry overwrites the previous
```

If `X = 30` arrives at indices `0`, `5`, `10` — only `{30: 10}` survives. When `70` arrives, the returned pair is `[10, currentIndex]` — the most recent `30`.

Depending on business requirements, three behaviors are possible:

- **First pair only** — store only the first `id` per number; ignore duplicates. Lowest storage cost.
- **Last pair only** — overwrite on each occurrence (current behavior). Moderate storage cost.
- **All pairs** — store a list of all `id`s; return all combinations. Highest storage cost.

Each mode requires different storage schema and resource allocation decisions that should be driven by the concrete business use case.

---

## Component Summary

- **Kafka (consumer group)** — stream ingestion; consistent-hash routing of elements to workers; automatic partition rebalancing on worker failure or scaling event
- **Node.js Worker cluster** — N replicas; stateless (all state in Redis/DynamoDB); Kafka offset committed post-write for at-least-once delivery; idempotent by design (Redis Lua script is safe on retry); scaled elastically via Kubernetes HPA based on Kafka consumer lag or CPU
- **Redis + Lua** — hot cache; atomic lookup/write for recent data (TTL ~1h)
- **RedisBloom cascade** — probabilistic filter; skips unnecessary DynamoDB lookups
- **DynamoDB** — cold storage; full-window complement store (TTL = T)
- **AWS SQS + DLQ consumer** — failure recovery; ensures DynamoDB writes survive transient failures
