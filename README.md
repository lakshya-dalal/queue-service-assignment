# Message Queues

This project implements a simple message-queue API with multiple backends. The current work adds:

- Task 1: priority-aware delivery for the in-memory queue.
- Task 2: a distributed Upstash Redis-backed queue accessed through the Upstash HTTP REST API.

## Quick Start

Run these commands from the repository root (the directory that contains `pom.xml`).
If Maven is installed but `mvn` is not on your shell `PATH`, use your local Maven binary path.

Run all tests:

```bash
mvn test
```

Run Task 1 tests only:

```bash
mvn -Dtest=InMemoryQueueTest test
```

Run Task 2 tests only:

```bash
mvn -Dtest=UpstashRedisQueueServiceTest test
```

Task 2 tests use a fake Redis script executor, so real Upstash credentials and network access are
not required for unit tests.

Current test counts:

- `InMemoryQueueTest`: 54
- `UpstashRedisQueueServiceTest`: 28
- `FileQueueTest`: 7
- Total: 89

## Project Map

| Task | Implementation | Tests | Design note |
| --- | --- | --- | --- |
| Task 1: In-memory priority queue | `src/main/java/com/example/InMemoryQueueService.java` | `src/test/java/com/example/InMemoryQueueTest.java` | `src/main/resources/TASK1_PRIORITY_QUEUE.md` |
| Task 2: Upstash Redis queue | `src/main/java/com/example/UpstashRedisQueueService.java` | `src/test/java/com/example/UpstashRedisQueueServiceTest.java` | `src/main/resources/TASK2_UPSTASH_REDIS_QUEUE.md` |

Supporting Task 2 files:

- `src/main/java/com/example/upstash/UpstashRedisConstants.java`: Redis Lua scripts and constants.
- `src/main/java/com/example/upstash/UpstashRedisHttpRedisScriptExecutor.java`: Upstash REST
  execution.
- `src/main/java/com/example/upstash/UpstashRedisJson.java`: JSON serialization/parsing for
  Upstash REST payloads.
- `src/main/java/com/example/UpstashRedisDemo.java`: manual smoke test against real Upstash Redis.

## Queue Contract

The common interface is `QueueService`:

```java
void push(String queueUrl, String messageBody);
Message pull(String queueUrl);
void delete(String queueUrl, String receiptId);
```

Queue semantics are SQS-like:

- `push` enqueues a visible message.
- `pull` returns one message and a receipt, then makes the message temporarily invisible.
- `delete` acknowledges a pulled message by receipt id.
- If a pulled message is not deleted before the visibility timeout, it becomes visible again.
- Delivery is at-least-once, not exactly-once.

Both Task 1 and Task 2 preserve this contract. Both also expose an implementation-specific
priority overload:

```java
void push(String queueUrl, String messageBody, int priority);
```

Higher numeric priority is delivered first. Messages with the same priority are delivered FIFO.
The default priority is `0`.

## Task 1 Summary

`InMemoryQueueService` now uses per-queue state with:

- `TreeSet` for visible messages ordered by priority descending, then sequence ascending.
- `TreeSet` for in-flight messages ordered by visibility expiry.
- `HashMap` for receipt lookup.
- One `ReentrantLock` per queue URL for thread-safe state transitions inside a single JVM.

This implementation is intentionally not distributed. Separate JVMs have separate memory, which is
why Task 2 uses Redis as a shared backend.

Full details: `src/main/resources/TASK1_PRIORITY_QUEUE.md`.

## Task 2 Summary

`UpstashRedisQueueService` implements the same queue contract on top of Upstash Redis. Redis is the
shared synchronization boundary across JVMs/pods.

`push`, `pull`, and `delete` are each executed as one Redis Lua script. Redis runs each script
atomically, so two consumers cannot claim the same visible message even when they call `pull`
concurrently from different service instances.

Redis key layout per logical queue:

- `seq`: monotonic sequence for FIFO tie-breaking.
- `visible`: sorted set of deliverable messages ordered by priority and sequence.
- `inflight`: sorted set of invisible messages ordered by visibility expiry.
- `body`, `priority`, `attempts`: metadata hashes.
- `receipt-member`, `member-receipt`: receipt maps for delete and stale receipt protection.

Redis was chosen over Kafka because this queue API is queue-shaped: receipt delete,
visibility timeout, redelivery, and priority ordering map directly to Redis data structures and Lua
atomicity. Kafka is better for streams/replay, but would require extra state to simulate this
queue contract.

Full details: `src/main/resources/TASK2_UPSTASH_REDIS_QUEUE.md`.

## Tradeoffs And Future Enhancements

Current boundaries:

- Delivery is at-least-once, not exactly-once. Consumers should treat message handling as
  idempotent.
- The in-memory queue is thread-safe inside one JVM, but it is not shared across service instances.
- Redis queue state survives application restarts because it is stored in Upstash Redis; durability
  depends on the selected Upstash Redis plan and persistence guarantees.
- Producer retries can create duplicate messages because the current API does not include a
  producer idempotency key.
- `pull` is non-blocking and returns `null` when the queue is empty; long polling is not part of the
  current interface.

Possible production hardening:

- Add producer idempotency keys to safely retry `push`.
- Add long polling or batch pull if the public API is allowed to evolve.
- Add a dead-letter queue policy for messages that exceed a maximum attempt count.
- Add metrics/logging for queue depth, in-flight count, redelivery count, and operation latency.
- Cache Lua scripts with `SCRIPT LOAD`/`EVALSHA` to reduce request payload size for high-volume use.
- Add integration tests against a disposable Upstash/Redis instance in CI while keeping the current
  fake Redis tests for fast unit coverage.

## Upstash Redis Configuration

For the manual smoke test, update the placeholder values in `.env` in the repository root:

```bash
UPSTASH_REDIS_REST_URL="<your-upstash-rest-url>"
UPSTASH_REDIS_REST_TOKEN="<your-upstash-rest-token>"
```

Optional:

```bash
UPSTASH_REDIS_NAMESPACE="queue-service"
UPSTASH_REDIS_HTTP_TIMEOUT_MILLIS="5000"
```

Redis visibility timeout is configured in one place:

```properties
upstashRedisVisibilityTimeoutSeconds = 10
```

Location: `src/main/resources/config.properties`.

Run the real Upstash smoke test:

```bash
set -a
source .env
set +a
mvn -q -DskipTests package
java -cp target/classes com.example.UpstashRedisDemo
```

Replace the placeholders in `.env` locally with your own Upstash connection details before running
the smoke test.

If you want repeatable demo output across runs, omit the queue URL argument and let the demo create
its own fresh queue URL. If you want to inspect a specific logical queue repeatedly, you can pass
your own queue URL as the first argument.

Then open the Upstash Data Browser and search for the key prefix:

```text
<namespace>:queue:
```

## Original Project Context

The project models message queues as a mechanism for local development, testing, and production
adapter implementations. Existing backends include:

- `InMemoryQueueService`: same-JVM producers and consumers.
- `FileQueueService`: same-host producers and consumers, including multiple JVMs on Unix-like
  systems.
- `SqsQueueService`: adapter shape for a production queue service.
- `UpstashRedisQueueService`: distributed Redis-backed implementation added for Task 2.

Config file: `src/main/resources/config.properties`.
