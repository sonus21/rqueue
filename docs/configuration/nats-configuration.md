---
layout: default
title: NATS Configuration
parent: Configuration
nav_order: 3
---

# NATS Configuration
{: .no_toc }

<details open markdown="block">
  <summary>Table of contents</summary>
  {: .text-delta }
1. TOC
{:toc}
</details>

---

Use **NATS JetStream** to process background jobs, retain events for replay, or
[process messages in order by key](#ordered-processing-by-partition-key).
Existing listeners can use ordinary delivery without setting a partition count.

{: .highlight }
Delayed and periodic delivery require **NATS 2.12 or later**. Rqueue detects
scheduling support at startup. Immediate keyed publishing works without scheduling.

---

## Quick Setup

### 1. Add the dependency

**Gradle**
```groovy
implementation 'com.github.sonus21:rqueue-spring-boot-starter:4.0.0-RELEASE'
implementation 'com.github.sonus21:rqueue-nats:4.0.0-RELEASE'
```

**Maven**
```xml
<dependency>
    <groupId>com.github.sonus21</groupId>
    <artifactId>rqueue-spring-boot-starter</artifactId>
    <version>4.0.0-RELEASE</version>
</dependency>
<dependency>
    <groupId>com.github.sonus21</groupId>
    <artifactId>rqueue-nats</artifactId>
    <version>4.0.0-RELEASE</version>
</dependency>
```

### 2. Configure `application.properties`

```properties
rqueue.backend=nats
rqueue.nats.connection.url=nats://localhost:4222
```

No `RedisConnectionFactory` bean is needed. All Rqueue listener, producer, and
middleware annotations work without any code changes.

### 3. Start NATS with JetStream enabled

```sh
# native binary
nats-server -js

# Docker
docker run -p 4222:4222 nats:latest -js
```

At startup, Rqueue's `NatsStreamValidator` and `NatsKvBucketValidator` provision all
required streams and KV buckets automatically.

---

## How the NATS Backend Works

This section describes the internals so you can reason about behaviour, tune
configuration, and diagnose issues.

### Streams and subjects

By default a queue maps to one **JetStream stream** and one **subject** derived
from the queue name. With the default `rqueue-js-` stream prefix and `rqueue.js.`
subject prefix, a queue named `orders` becomes:

| Resource | Name |
|---|---|
| Stream | `rqueue-js-orders` |
| Subject | `rqueue.js.orders` |

Priority sub-queues each get their own stream and subject:

| Purpose | Stream | Subject |
|---|---|---|
| Main | `rqueue-js-orders` | `rqueue.js.orders` |
| Priority: high | `rqueue-js-orders_high` | `rqueue.js.orders_high` |
| DLQ | `rqueue-js-orders-dlq` | `rqueue.js.orders.dlq` |

Streams and subjects are provisioned once at startup by `NatsStreamValidator` — there
is no per-publish `getStreamInfo` round-trip.

### Ordered processing by partition key

For payments, use the account ID as the key. A debit and a credit for that account
must run in order, even when different workers handle them. A payment on another
partition can proceed while the debit is retrying.

#### Configure the listener

```java
@RqueueListener(
    value = "payments",
    partitionCount = "${payments.partitions:4}",
    concurrency = "4")
public void process(Payment payment) {
    ledger.apply(payment);
}
```

Leave `partitionCount` unset for ordinary delivery. A positive integer enables
partitioning. The placeholder above defaults to four. A count of one serializes
all keys. Zero, negative values, and named priorities fail at startup.

The count fixes how many partitions exist. Concurrency sets how many handlers
a worker can run at once. Two keys can share a partition, so increasing worker
concurrency beyond the partition count cannot increase parallelism within a group.

The dashboard shows **Partitions** on the queue detail page for partitioned
queues. At startup, the listener saves the count in the queue configuration
and updates older records. The JetStream subjects still determine which
partition layout is valid.

#### Publish with the existing enqueuer

Use `RqueueMessageEnqueuer` or `ReactiveRqueueMessageEnqueuer`. The same bean can
publish to ordinary and partitioned queues. Choose one of these calls per payment.

```java
// Let Rqueue generate the message ID.
String id = enqueuer.enqueueWithKey("payments", accountId, payment);

// Or supply an ID for this payment, keeping the account ID as the routing key.
boolean accepted = enqueuer.enqueueWithKey("payments", accountId, paymentId, payment);
```

The key must be a nonblank string. Use a distinct message ID for each payment.
Reusing an account ID as the message ID can cause JetStream to deduplicate
different payments. The listener receives the original payload. A partitioned
queue rejects unkeyed sends, and an ordinary queue rejects keyed sends.

| Operation | Example with a generated message ID |
|---|---|
| Send now | `enqueueWithKey("payments", accountId, payment)` |
| Set the retry count | `enqueueWithKeyAndRetry("payments", accountId, payment, 3)` |
| Delay by 30 seconds | `enqueueInWithKey("payments", accountId, payment, 30_000L)` |
| Repeat every minute | `enqueuePeriodicWithKey("checks", accountId, check, 60_000L)` |

Each method accepts an optional message ID immediately after the key. The reactive
versions return `Mono<String>` for a generated ID and `Mono<Boolean>` for a supplied
ID. Return the publisher from the reactive chain so it gets subscribed.

A service without a local listener must register each destination once at startup.
Use the same count and queue mode as the listener. Skip this step when the
listener already registers the queue in the same application.

```java
endpointManager.registerQueue("payments", 4);
endpointManager.registerQueue("tenant-events", QueueType.STREAM, 4);
```

#### Replay tenant events

Use `QueueType.STREAM` from the first publish if you need replay. In the default
queue mode, JetStream removes acknowledged messages. In stream mode each named
consumer group tracks its own progress over the retained events.

```java
@RqueueListener(value = "tenant-events", mode = QueueType.STREAM,
    partitionCount = "4", consumerName = "live")
public void project(TenantEvent event) {
    currentIndex.apply(event);
}

@RqueueListener(value = "tenant-events", mode = QueueType.STREAM,
    partitionCount = "4", consumerName = "rebuild-v2")
public void rebuild(TenantEvent event) {
    nextIndex.apply(event);
}
```

Publish with `enqueuer.enqueueWithKey("tenant-events", tenantId, event)`.
Starting `rebuild-v2` with a new consumer name replays retained events without
moving the `live` group's position. Reusing a name resumes that group's progress.
The tenant ID controls ordering. Both listeners still receive events for **all**
tenants, so filter in the handler for a single-tenant rebuild.

#### Ordering, failures, and redrive

* **Order** follows JetStream acceptance on each work subject. Coordinate concurrent
  publishers when business order matters. Scheduled messages enter the partition
  when their schedule fires.
* **Retries** block the partition until the head message succeeds, is discarded,
  moves to a dead-letter queue (DLQ), or reaches its delivery limit. Other partitions
  continue. Delivery is at least once. Make handlers idempotent and finish side effects
  before returning. Set `visibilityTimeout` above the longest processing time or
  call `job.updateVisibilityTimeout(...)` to prevent overlapping attempts.
* **DLQ redrive** uses the dashboard's **Move** action. Rqueue copies the hash into
  the DLQ and computes the destination partition using its registered count. A
  missing or malformed hash leaves the source message in place. A redriven message
  joins the destination at the end of the queue.
* **Changing the count** requires a new stream. Stop publishers, drain outstanding
  work including scheduled deliveries, then switch publishers and workers together.
  Rqueue rejects incompatible stream layouts to preserve ordering.

#### Routing details

Rqueue uses [Kafka’s keyed partitioning algorithm](https://github.com/apache/kafka/blob/4.1.0/clients/src/main/java/org/apache/kafka/clients/producer/internals/BuiltInPartitioner.java).
It hashes the UTF-8 key with 32-bit Murmur2 (seed `0x9747b28c`) and computes
`(hash & 0x7fffffff) % partitionCount`. With four partitions, `tenant-a` maps to
partition 3 and `tenant-b` to partition 2.

JetStream stores the full signed decimal hash in `X-RQ-Partition-Hash`. Rqueue
discards the routing key after hashing and adds neither value to the serialized
`RqueueMessage`. Retries retain the header. Periodic scheduling copies it to
each new delivery.

The payments example uses one stream with work subjects `rqueue.js.payments.partition.0`
through `rqueue.js.payments.partition.3`. Each group has one filtered durable
consumer per partition with explicit acknowledgments and `maxAckPending=1`.

### Pull consumers and the poll loop

Rqueue uses **durable pull consumers**. For unpartitioned queues each
`(stream, consumerName)` pair has exactly one durable consumer created lazily on the
first `pop()` call and cached in-process. The poll loop calls `fetchMessages(batchSize,
fetchWait)` in a tight loop:

1. Server returns up to `batchSize` messages.
2. Each message is dispatched to the listener thread pool.
3. On success the listener calls `message.ack()` — the server removes it from the
   consumer's pending set.
4. On failure or exception the listener calls `message.nak()` — the server immediately
   redelivers (up to `maxDeliver` times), then routes to the DLQ stream.
5. If no messages arrive within `fetchWait`, the fetch returns empty and the loop
   starts the next fetch immediately.

`ackWait` is the server-side timer: if the consumer holds a message longer than
`ackWait` without acking, naking, or sending a keep-alive, the server redelivers it.
This is the single most important consumer knob — set it longer than your slowest
handler.

### Metadata storage (KV buckets)

State that the Redis backend stores in keys, hashes, and sorted sets is stored in
**JetStream KV buckets**:

| Bucket | What it holds |
|---|---|
| `rqueue-system-config` | Shared queue-name index using the configured prefix and queues suffix; no TTL. |
| `rqueue-queue-config` | Per-queue configuration, including partition count, DLQ wiring, and paused flag |
| `rqueue-message-metadata` | Per-message delivery status, retry count, soft-delete flag |
| `rqueue-jobs` | Job execution history keyed by message ID |
| `rqueue-locks` | Distributed locks for scheduler leadership |
| `rqueue-workers` | Worker process info (host, PID, last-seen) |
| `rqueue-worker-heartbeats` | Per-(queue, worker) heartbeat timestamps |

KV entries are readable via `nats kv get <bucket> <key>` and are stored as JSON,
making them straightforward to inspect without any Rqueue tooling.

The dashboard reads queue names from a single key in `rqueue-system-config`, derived from
`rqueue.key.prefix` and `rqueue.queues.key.suffix` (defaults: `__rq::` and `queues`),
then sanitized for NATS KV (`__rq__queues` by default).
Applications merge their listener queue names into this index on startup using atomic revision
checks, even when queue configurations are unchanged. Dashboard requests do not scan the
configuration bucket. After upgrading, restart all worker applications to populate the index;
queues belonging only to applications that have not restarted are not included yet.

### Scheduled and delayed messages (NATS ≥ 2.12)

For a delayed publish, Rqueue sends a message to `<base>.sched.<messageId>`.
JetStream delivers it to `Nats-Schedule-Target` at the specified UTC time.
For example, a delayed payment assigned to partition 3 uses these headers.

```text
Nats-Schedule: @at 2026-05-09T12:30:00Z
Nats-Schedule-Target: rqueue.js.payments.partition.3
Nats-Rollup: sub
X-RQ-Partition-Hash: -502566269
```

Rqueue also sends `Nats-Msg-Id` and `Rqueue-Process-At`. For periodic jobs,
the worker schedules the next occurrence before invoking the handler. It advances
the previous scheduled time by one period and carries forward the partition hash.

### Deduplication key shape

Every scheduled or periodic publish includes a `Nats-Msg-Id` header with the form
`<messageId>-at-<processAtMs>`. This key shape has two important properties:

* **Periodic messages** — consecutive periods have different `processAt` values, so
  each period gets a unique key and is not dropped as a duplicate.
* **Retries** — a retry for the same delivery shares the same `processAt`, so if the
  handler crashes and the producer publishes the same message twice before the
  dedup window expires, JetStream silently drops the second publish.

Deduplication is managed server-side using JetStream's built-in dedup mechanism with
its server default window.

### Long-running jobs and keep-alive

If a handler runs longer than `ackWait`, the NATS server redelivers the message
assuming the consumer died. To prevent this, the handler can send a **WIP
(work-in-progress)** signal every `<ackWait / 2` using the `Job` handle:

```java
@RqueueListener(value = "reports", visibilityTimeout = "60000") // ackWait = 60 s
void generateReport(String payload, @Header(RqueueMessageHeaders.JOB) Job job) {
    for (int chunk = 0; chunk < totalChunks; chunk++) {
        processChunk(chunk);
        // reset the 60-second ackWait timer every 30 seconds
        job.updateVisibilityTimeout(Duration.ofSeconds(30));
    }
}
```

`job.updateVisibilityTimeout(duration)` issues a NATS `+WIP` ack that resets the
consumer's `ackWait` timer without acknowledging the message. The server will not
redeliver as long as keep-alive signals arrive before each `ackWait` expiry.

{: .warning }
Forgetting to call `updateVisibilityTimeout` on a long handler causes the message to be
redelivered to another consumer while the original handler is still running, resulting
in **duplicate processing**. Set `visibilityTimeout` to at least 2× your expected
handler duration and send keep-alives at half that interval.

### Dashboard operations

The NATS backend supports the full explore panel:

* **Browse messages** — `peek()` walks the JetStream stream by sequence number via
  `JetStreamManagement.getMessage()`.
* **Move messages** — `moveMessage()` reads each message from the source stream,
  republishes it to the destination stream (stripping `Nats-Msg-Id` to avoid dedup
  collisions), then hard-deletes the source sequence. Use this operation for DLQ
  redrive. It routes using the saved hash and the destination’s partition count.
  If a partitioned destination requires a missing or invalid hash, the source
  message stays in place.
* **Re-enqueue** — `enqueueMessage()` looks up the `RqueueMessage` from the metadata
  store and republishes it immediately without a `Nats-Schedule` header so the
  poller picks it up on its next fetch. Metadata alone has no partition hash.
  For a partitioned queue, move the original JetStream message from the DLQ
  or publish with `enqueueWithKey` using the original key.
* **Soft-delete** — marks the metadata record as deleted; the stream message persists
  (JetStream streams are append-only), but the dashboard and consumers honor the
  `deleted` flag.

{: .note }
**Purge queue** (the "make empty" dashboard action) is **not supported** — purging a
JetStream stream is a destructive admin operation. Use `nats stream purge <stream>` or
the NATS dashboard directly.

---

## Connection Properties

All connection properties are under the `rqueue.nats.connection` prefix.

| Property | Type | Default | Description |
|---|---|---|---|
| `url` | `String` | `nats://localhost:4222` | Single NATS server URL. |
| `username` | `String` | — | Username for username/password authentication. |
| `password` | `String` | — | Password for username/password authentication. |
| `token` | `String` | — | Token for token-based authentication. |
| `credentials-path` | `String` | — | Path to a `.creds` file for NKey/JWT authentication. |
| `tls` | `boolean` | `false` | Enable TLS for the connection. |
| `connection-name` | `String` | — | Logical name visible in NATS server monitoring. |
| `connect-timeout` | `Duration` | (client default) | Maximum time to wait for initial connection. |
| `reconnect-wait` | `Duration` | (client default) | Time to wait between reconnect attempts. |
| `max-reconnects` | `int` | `-1` (unlimited) | Maximum reconnect attempts. |
| `ping-interval` | `Duration` | (client default) | Interval between server pings. |

### Authentication examples

**Token authentication**
```properties
rqueue.nats.connection.token=s3cr3t
```

**Username / password**
```properties
rqueue.nats.connection.username=rqueue
rqueue.nats.connection.password=s3cr3t
```

**NKey / JWT credentials file**
```properties
rqueue.nats.connection.credentials-path=/etc/nats/rqueue.creds
```

### Connection resilience

```properties
# Retry for up to 10 minutes (120 attempts × 5 s wait)
rqueue.nats.connection.max-reconnects=120
rqueue.nats.connection.reconnect-wait=5s
```

Set `max-reconnects=-1` (the default) for unlimited retries in production — NATS
reconnects silently to any cluster node without dropping in-flight messages.

---

## Stream Properties

Each registered queue maps to one or more JetStream streams. The defaults below apply
to every stream Rqueue creates. All properties are under `rqueue.nats.stream`.

| Property | Type | Default | Description |
|---|---|---|---|
| `replicas` | `int` | `1` | Number of stream replicas. Must not exceed the number of JetStream-enabled servers in the cluster. |
| `storage` | `String` | `FILE` | Storage backend: `FILE` (durable) or `MEMORY` (faster, lost on restart). |
| `retention` | `String` | `LIMITS` | Retention policy: `LIMITS`, `INTEREST`, or `WORK_QUEUE`. |
| `max-age` | `Duration` | `14d` | Maximum age of messages before automatic removal. |
| `max-bytes` | `long` | `-1` (unlimited) | Maximum total stream size in bytes. |
| `max-messages` | `long` | `-1` (unlimited) | Maximum number of messages in the stream. |
| `discard-policy` | `String` | `OLD` | What to discard when limits are hit: `OLD` (oldest messages) or `NEW` (reject new publishes). |

### Retention policy guide

| Value | When to use |
|---|---|
| `LIMITS` (default) | General-purpose queues. Messages are kept until age/size limits are hit. |
| `INTEREST` | Fan-out / pub-sub patterns. Messages are removed once every active consumer has acked. |
| `WORK_QUEUE` | Lowest storage overhead. Message is removed as soon as **any** consumer acks it. Use only for non-fan-out queues. |

{: .warning }
`WORK_QUEUE` retention deletes the message on the first ack, regardless of which
consumer acked it. Do not use it if multiple independent consumers (different
`consumerName` values) need to process the same message.

### Three-replica production setup

```properties
rqueue.nats.stream.replicas=3
rqueue.nats.stream.storage=FILE
rqueue.nats.stream.max-age=7d
```

---

## Consumer Properties

Consumer properties control the durable pull consumers Rqueue creates for each
`(queue, consumerName)` pair. All properties are under `rqueue.nats.consumer`.

| Property | Type | Default | Description |
|---|---|---|---|
| `ack-wait` | `Duration` | `30s` | Time the server waits for an ack before redelivering. Must be longer than your slowest message handler. |
| `max-deliver` | `long` | `3` | Delivery attempts before a message is forwarded to the DLQ. |
| `max-ack-pending` | `long` | `1000` | Maximum unacked messages per consumer. Ordered partitions always use 1. |
| `fetch-wait` | `Duration` | `2s` | How long `pop()` blocks waiting for messages before returning empty. |

{: .warning }
`ack-wait` is the most critical consumer setting. If a handler takes longer than
`ack-wait`, the server redelivers the message to another consumer **while the original
handler is still running**, causing duplicate processing. Set it to at least 2× your
99th-percentile handler latency. For long-running handlers, use
`job.updateVisibilityTimeout()` to send keep-alive signals (see
[Long-running jobs and keep-alive](#long-running-jobs-and-keep-alive)).

### Tuning for slow handlers

```properties
# Handlers can take up to 5 minutes; add 20% headroom
rqueue.nats.consumer.ack-wait=6m
# Give each message 5 delivery attempts before DLQ
rqueue.nats.consumer.max-deliver=5
```

### Tuning for high-throughput queues

```properties
# Allow more unacked messages in-flight
rqueue.nats.consumer.max-ack-pending=5000
# Reduce idle wait to pick up bursts faster
rqueue.nats.consumer.fetch-wait=500ms
```

---

## Naming Properties

Naming properties control how stream and subject names are derived from queue names.
All properties are under `rqueue.nats.naming`.

| Property | Type | Default | Description |
|---|---|---|---|
| `stream-prefix` | `String` | `rqueue-js-` | Prefix for every JetStream stream name. |
| `subject-prefix` | `String` | `rqueue.js.` | Prefix for every JetStream subject. |
| `dlq-suffix` | `String` | `-dlq` | Suffix appended to stream and subject names for DLQ streams. |

{: .warning }
Change the prefixes **before the first deployment**. Renaming them afterward requires
manually migrating or recreating all streams and updating all KV bucket entries.

---

## Auto-Provisioning

### Streams (`rqueue.nats.auto-create-streams`)

When `true` (default), `NatsStreamValidator` creates every required stream at startup,
immediately after all `@RqueueListener` methods are registered and before message
pollers start. This means the hot publish/pop path never pays a `getStreamInfo`
round-trip to confirm stream existence.

Set to `false` for accounts where credentials lack `add_stream` permission. The
validator will instead check that every required stream exists and abort boot with a
clear `IllegalStateException` listing all missing streams — a deterministic startup
failure rather than a `stream not found` error on first enqueue.

### DLQ streams (`rqueue.nats.auto-create-dlq-stream`)

When `true`, a dead-letter stream is automatically created for every queue whose
`@RqueueListener` declares a `deadLetterQueue`. Default is `false` — enable it when
you want the DLQ stream provisioned alongside the main stream without pre-creating it
manually.

### Consumers (`rqueue.nats.auto-create-consumers`)

When `true` (default), durable pull consumers are created lazily on the first `pop`
call for each `(stream, consumerName)` pair and the subscription is cached in-process.
There is no per-pop round-trip after warm-up.

Set to `false` to fail-fast on missing consumers instead of creating them.

### KV buckets (`rqueue.nats.auto-create-kv-buckets`)

When `true` (default), each store lazily creates its bucket on first use. When `false`,
`NatsKvBucketValidator` walks every bucket at startup and aborts boot listing any that
are missing.

---

## Locked-Down JetStream Accounts

For deployments where application credentials cannot call `add_stream` or `kv_create`
at runtime, disable all auto-provisioning and pre-create every resource before
starting the application:

```properties
rqueue.nats.auto-create-streams=false
rqueue.nats.auto-create-consumers=false
rqueue.nats.auto-create-dlq-stream=false
rqueue.nats.auto-create-kv-buckets=false
```

### Pre-creating streams

For a queue `orders` with a DLQ:

```sh
nats stream add rqueue-js-orders \
    --subjects "rqueue.js.orders" \
    --storage file --replicas 3 --retention limits

nats stream add rqueue-js-orders-dlq \
    --subjects "rqueue.js.orders.dlq" \
    --storage file --replicas 3 --retention limits
```

For priority sub-queues (`high`, `low`):

```sh
nats stream add rqueue-js-orders_high \
    --subjects "rqueue.js.orders_high" \
    --storage file --replicas 3 --retention limits

nats stream add rqueue-js-orders_low \
    --subjects "rqueue.js.orders_low" \
    --storage file --replicas 3 --retention limits
```

### Pre-creating KV buckets

Match TTL values to your `rqueue.worker.registry.*` settings:

```sh
# Persistent state — no TTL
nats kv add rqueue-system-config     --replicas=3 --storage=file
nats kv add rqueue-queue-config      --replicas=3 --storage=file
nats kv add rqueue-message-metadata  --replicas=3 --storage=file

# Job history — match rqueue.message.durability (default 7 days)
nats kv add rqueue-jobs              --replicas=3 --storage=file --ttl=7d

# Locks — cover your longest expected lock hold
nats kv add rqueue-locks             --replicas=3 --storage=file --ttl=10m

# Worker registry — match rqueue.worker.registry.worker.ttl (default 300 s)
nats kv add rqueue-workers           --replicas=3 --storage=file --ttl=5m

# Queue heartbeats — match rqueue.worker.registry.queue.ttl (default 3600 s)
nats kv add rqueue-worker-heartbeats --replicas=3 --storage=file --ttl=1h
```

{: .warning }
KV bucket TTLs are immutable after creation. To change a TTL, delete the bucket and
recreate it. Do not delete `rqueue-queue-config` without backing it up first — it
stores all registered queue configurations.

---

## Inspecting Runtime State

Use the `nats` CLI to inspect what Rqueue has created:

```sh
# List all Rqueue streams
nats stream ls | grep rqueue-js-

# Show message counts and consumer lag per queue
nats stream info rqueue-js-orders

# List KV buckets
nats kv ls | grep rqueue-

# Inspect queue configuration
nats kv get rqueue-queue-config orders

# Inspect message metadata (delivery status, retry count)
nats kv get rqueue-message-metadata <messageId>

# Manually purge a queue (dashboard "make empty" is not supported)
nats stream purge rqueue-js-orders
```

---

## Pitfalls

### `ack-wait` shorter than handler duration → duplicate processing

The most common NATS pitfall. If your handler takes longer than `ack-wait`, the server
considers the consumer dead and redelivers the message to another poller instance. Both
instances run the handler concurrently. To avoid this:

* Set `ack-wait` to at least 2× your slowest handler's P99 latency.
* For unpredictably long handlers, call `job.updateVisibilityTimeout(duration)` at
  regular intervals to send keep-alive (`+WIP`) signals and reset the timer.

### Long-running jobs without keep-alive get redelivered

A handler sleeping or doing I/O for longer than `ack-wait` will be redelivered even if
it eventually succeeds. `visibilityTimeout` on `@RqueueListener` sets the initial
`ack-wait`, but you must also send periodic keep-alives:

```java
@RqueueListener(value = "etl-job", visibilityTimeout = "120000") // 2-minute ack-wait
void runEtl(String id, @Header(RqueueMessageHeaders.JOB) Job job) {
    // send a +WIP signal every 60 seconds to keep the server from redelivering
    scheduledExecutor.scheduleAtFixedRate(
        () -> job.updateVisibilityTimeout(Duration.ofSeconds(60)),
        60, 60, TimeUnit.SECONDS);
    doHeavyWork(id);
}
```

### Scheduling requires NATS ≥ 2.12

Delayed and periodic publishes require NATS 2.12 or later. Rqueue detects the server version at startup and sets the
`supportsDelayedEnqueue` capability flag accordingly. You can check it programmatically:

```java
@Autowired MessageBroker broker;

if (broker.capabilities().supportsDelayedEnqueue()) {
    enqueuer.enqueueIn("reports", payload, Duration.ofMinutes(5));
} else {
    enqueuer.enqueue("reports", payload); // fall back to immediate
}
```

### Duplicate publish when a periodic job retries

Rqueue schedules the next occurrence before running the handler. If the handler
fails, a retry can schedule that same occurrence again. Within the deduplication
window, JetStream keeps the first publish and suppresses the duplicate. Check
`Nats-Msg-Id` to distinguish retries from distinct occurrences. Each new period
has a different scheduled time. Keep the handler idempotent because JetStream can
redeliver the current occurrence.

### `WORK_QUEUE` retention deletes on first ack

With `retention=WORK_QUEUE`, a message is removed from the stream as soon as the
first consumer acks it — even if other consumer groups have not processed it. Only use
this retention policy when a single consumer group processes each stream.

### Priority weighting is not enforced

`@RqueueListener(priority = "high=10,low=1")` registers correctly, but the NATS
backend does not honor the numeric weights — it polls each priority sub-queue with equal
frequency. If strict prioritization is required, use the Redis backend.

### Elastic concurrency collapses to `max`

`concurrency = "2-10"` (min–max) always runs at `max` (10 threads) on NATS because
JetStream pull consumers do not have a push-based back-pressure signal that Rqueue
can use to scale down. All threads poll continuously.

### `makeEmpty` (purge queue) is unsupported from the dashboard

The dashboard "empty queue" action returns "not supported" on NATS. Purge via CLI:

```sh
nats stream purge rqueue-js-<queueName> --force
```

### Cluster `replicas` must not exceed server count

Setting `rqueue.nats.stream.replicas=3` on a single-node NATS server causes stream
creation to fail at startup. Match `replicas` to the number of JetStream-enabled nodes
in your cluster (or leave it at `1` for single-node deployments).

---

## Feature Comparison

| Feature | Redis backend | NATS backend |
|---|---|---|
| Immediate enqueue | Supported | Supported |
| Ordered partitions (`partitionCount` and `enqueueWithKey`) | Unsupported | One outstanding delivery per partition per group |
| `enqueueIn` / `enqueueAt` (delayed) | Supported | Supported on NATS ≥ 2.12 |
| `enqueuePeriodic` (recurring) | Supported | Supported on NATS ≥ 2.12 |
| Long-running job keep-alive | Supported | Supported via `job.updateVisibilityTimeout()` → `+WIP` |
| Priority queues | Full support | Registered; weighting not honored |
| Elastic concurrency | Supported | Falls back to `max` |
| `@RqueueHandler(primary)` | Supported | Ignored with boot warning |
| Dashboard explore / browse | Full support | Full support |
| Dashboard move messages | Supported | Supported |
| Dashboard re-enqueue | Supported | Ordinary queues only. Use move for partitioned DLQ redrive. |
| Dashboard purge queue | Supported | Not supported — use `nats stream purge` |
| Charts and stats graphs | Supported | Queue sizes only |
| Reactive enqueue | Supported | Supported |
| Reactive listener container | Supported | Enqueue side only |
| Scheduled message introspection | Supported | Not supported (no scheduled ZSET) |
| Server-side cron jobs | Supported | Not supported |
