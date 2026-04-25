# Task 2 - Upstash Redis Queue

## Summary

This implementation adds a Redis-backed `QueueService` using Upstash REST APIs. Redis stores the
queue state, and each queue transition is executed as one Lua script so multiple JVMs or pods can
use the same queue without Java-level locks.

The implementation preserves the base queue contract:

- `push(queueUrl, body)` enqueues a visible message.
- `pull(queueUrl)` returns one message plus a receipt and makes it temporarily invisible.
- `delete(queueUrl, receiptId)` acknowledges a pulled message.
- If a message is not deleted before the visibility timeout, it becomes visible again.

It also keeps the priority behavior from Task 1:

- Higher numeric priority is delivered first.
- Messages with the same priority are delivered FIFO.
- Default priority is `0`.

## Code Map

- `src/main/java/com/example/UpstashRedisQueueService.java`: queue semantics, key layout, and
  configuration loading.
- `src/main/java/com/example/upstash/UpstashRedisConstants.java`: Redis Lua scripts and constants.
- `src/main/java/com/example/upstash/UpstashRedisHttpRedisScriptExecutor.java`: Upstash REST
  request execution.
- `src/main/java/com/example/upstash/UpstashRedisJson.java`: small JSON utility for Upstash REST
  payloads/responses.
- `src/main/java/com/example/UpstashRedisDemo.java`: manual smoke test against a real Upstash
  Redis database.
- `src/test/java/com/example/UpstashRedisQueueServiceTest.java`: Task 2 unit tests using a fake
  Redis script executor.

## Public API

The original `QueueService` interface remains unchanged:

```java
void push(String queueUrl, String messageBody);
Message pull(String queueUrl);
void delete(String queueUrl, String receiptId);
```

`UpstashRedisQueueService` adds an overload for priority:

```java
void push(String queueUrl, String messageBody, int priority);
```

## Redis Key Layout

Each logical queue uses keys under:

`<namespace>:queue:<sha256(queueUrl)>:<suffix>`

| Suffix | Type | Purpose |
| --- | --- | --- |
| `seq` | counter | Allocates monotonic sequence numbers for FIFO tie-breaking |
| `visible` | sorted set | Stores deliverable messages ordered by priority and sequence |
| `inflight` | sorted set | Stores invisible messages scored by visibility-expiry time |
| `body` | hash | Stores message body by internal member id |
| `priority` | hash | Stores priority for re-queueing after visibility expiry |
| `attempts` | hash | Stores delivery attempt count |
| `receipt-member` | hash | Maps receipt id to internal member id for delete |
| `member-receipt` | hash | Maps member id to current receipt so stale receipts can be invalidated |

These keys are intentionally separate because they support different access patterns. Collapsing
them would make stale receipt handling, redelivery, or deterministic priority/FIFO ordering weaker.

Message bodies and metadata are stored in per-queue Redis hashes (`body`, `priority`, `attempts`)
rather than one Redis key per message. This keeps the Lua scripts operating on a fixed set of queue
keys and makes cleanup straightforward with `HDEL <hash> <memberId>`. `HGET body <memberId>` reads a
single field, not the entire hash.

For very high-depth queues, a production version could move to bucketed hashes or per-message keys
to avoid very large hot hashes. That adds more key-management complexity and, in Redis Cluster
setups, requires careful key-slot design for multi-key Lua scripts.

## Distributed Safety

`push`, `pull`, and `delete` are implemented as Redis Lua scripts. Redis runs each script
atomically, so two consumers cannot claim the same visible message even when they run in different
processes.

`pull` uses Redis server time to promote expired in-flight messages before claiming the next visible
message. This avoids relying on application host clocks being synchronized.

`delete` also promotes expired messages first. That means an expired receipt cannot delete a
message that has already become eligible for redelivery.

## Why Redis Over Kafka

Redis was chosen because the existing project contract is queue-shaped:

- A consumer receives a receipt.
- A pulled message becomes invisible for a visibility timeout.
- `delete` acknowledges a specific in-flight delivery.
- Expired messages are redelivered.
- Priority ordering is required by Task 1 and preserved here.

Redis sorted sets, hashes, counters, and Lua scripts map directly to these needs. Kafka is excellent
for durable event streams and replay, but this implementation would require additional state outside
Kafka to model receipt deletes, visibility timeout, and priority-aware redelivery.

## Configuration

Required for real Upstash usage:

- `UPSTASH_REDIS_REST_URL`
- `UPSTASH_REDIS_REST_TOKEN`

Optional:

- `UPSTASH_REDIS_NAMESPACE`
- `UPSTASH_REDIS_HTTP_TIMEOUT_MILLIS`

Visibility timeout is configured in `src/main/resources/config.properties` with:

`upstashRedisVisibilityTimeoutSeconds`

This is the single source of truth for Redis visibility timeout.

## Manual Smoke Test

Run instructions live in the root `README.md` so there is one canonical place for executable
commands.

Then open the Upstash Data Browser and search for:

`<namespace>:queue:`

When no queue URL is passed, the demo creates a fresh queue URL so repeated runs remain
deterministic. The demo pulls three messages and deletes only the first one, so some in-flight keys
are expected until the remaining messages are deleted or their visibility timeout expires.

## Test Coverage

Run instructions live in the root `README.md` so there is one canonical place for executable
commands.

The Redis tests use a deterministic fake Redis script executor and do not require network access or
real Upstash credentials.

Current count: `UpstashRedisQueueServiceTest` has 28 tests.

Covered behavior:

- Basic push, pull, delete flow
- Empty queue pull
- Priority ordering and FIFO within the same priority
- Priority-order parity with the in-memory queue
- Visibility timeout redelivery
- Fresh receipt id and incremented attempts on redelivery
- Stale and expired receipt safety
- Concurrent pulls across service instances
- Queue URL and namespace isolation
- Input validation
- Config fallback behavior
- JSON escaping and Upstash response parsing

## Complexity

Let:

- `V` = number of currently visible messages in the queue
- `I` = number of in-flight (invisible) messages in the queue
- `E` = number of expired in-flight messages promoted during one `pull` or `delete` call

All operations are executed as one Redis Lua script, so the complexity below is the Redis
data-structure work performed inside that atomic script.

- `push(queueUrl, body, priority)`: `O(log V)`
- `pull(queueUrl)`: `O(E * (log I + log V) + log V + log I)`
- `delete(queueUrl, receiptId)`: `O(E * (log I + log V) + log I)`

## Known Tradeoffs

- Delivery is at-least-once, not exactly-once.
- Producer retries can create duplicates because the current API does not provide a producer
  idempotency key.
- No long polling, dead-letter queue, metrics, or `EVALSHA` script caching is included.
- Durability survives application restarts because data is stored in Upstash Redis; Redis-service
  durability follows the selected Upstash plan and persistence guarantees.
- Lua scripts serialize each queue state transition on Redis. This is the desired correctness model,
  but very high throughput would require sharding, batching, or a different backend tradeoff.

## Future Enhancements

- Add producer idempotency keys so clients can safely retry `push` after timeouts.
- Add long polling or batch pull if the `QueueService` API is allowed to evolve.
- Add a dead-letter queue policy based on maximum delivery attempts.
- Add metrics and structured logs for visible depth, in-flight depth, redeliveries, and latency.
- Use `SCRIPT LOAD`/`EVALSHA` to avoid sending full Lua scripts on every request in high-volume
  deployments.
- Add integration tests against a disposable Redis/Upstash environment while retaining the current
  fake Redis unit tests for deterministic local coverage.
