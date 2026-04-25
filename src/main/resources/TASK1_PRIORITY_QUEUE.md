# Task 1 - In-Memory Priority Queue

## Summary

This implementation adds priority-aware delivery to `InMemoryQueueService`.

- It is a single-JVM, in-memory queue.
- It is thread-safe for concurrent producers and consumers inside one process.
- It is not a distributed queue. Separate service instances have separate memory.
- Higher numeric priority is delivered first.
- Messages with the same priority are delivered FIFO.
- Existing callers using `push(queueUrl, body)` keep working with default priority `0`.

## Code Map

- `src/main/java/com/example/InMemoryQueueService.java`: priority queue implementation and
  per-queue locking.
- `src/main/java/com/example/Message.java`: public message model with receipt, priority, and
  attempts.
- `src/test/java/com/example/InMemoryQueueTest.java`: Task 1 unit tests.
- `src/main/resources/config.properties`: visibility timeout configuration.

## Public API

The original `QueueService` interface remains unchanged:

```java
void push(String queueUrl, String messageBody);
Message pull(String queueUrl);
void delete(String queueUrl, String receiptId);
```

`InMemoryQueueService` adds an overload for priority:

```java
void push(String queueUrl, String messageBody, int priority);
```

## Delivery Semantics

- `push` inserts a visible message.
- `pull` returns the highest-priority visible message.
- If multiple visible messages have the same priority, `pull` returns the one pushed first.
- A pulled message is moved to in-flight state and hidden for the visibility timeout.
- `pull` returns a fresh receipt id for that delivery.
- `delete` removes only an in-flight message with a matching current receipt id.
- If a message is not deleted before the visibility timeout expires, it becomes visible again.
- Redelivery increments `attempts` and gets a new receipt id.

## Data Structures

Each queue URL has an isolated `PriorityQueueState` containing:

- `visibleEntries`: `TreeSet<QueueEntry>` ordered by priority descending, then sequence ascending.
- `invisibleEntries`: `TreeSet<QueueEntry>` ordered by visibility expiry time ascending, then sequence.
- `inflightByReceiptId`: `HashMap<String, QueueEntry>` for direct receipt lookup.
- `lock`: one `ReentrantLock` per queue URL.

`QueueEntry` is internal state. It stores body, priority, monotonic sequence, attempts, visibility time, and current receipt id. Keeping this separate from public `Message` avoids exposing mutable queue internals to consumers.

## Why This Shape

A naive implementation can scan all queued messages during `pull` to find the best visible message. That is simple, but it makes `pull` O(n) and weakens the queue abstraction under load.

This implementation keeps visible and in-flight messages in separate ordered structures:

- `visibleEntries.pollFirst()` gives the next deliverable message directly.
- `invisibleEntries.first()` tells whether the earliest in-flight message has expired.
- Expiry promotion stops at the first non-expired entry.
- Receipt deletion uses direct lookup before removing from the in-flight ordered set.

## Complexity

Let `n` be the number of messages currently tracked for one queue URL.
Let `k` be the number of newly expired in-flight messages that are promoted back to visible during
one `pull` call.

- `push`: O(log n)
- `pull`: O(k log n + log n)
- `delete`: O(1) receipt lookup plus O(log n) removal from the in-flight set

## Thread Safety

`ConcurrentHashMap` is used for queue URL lookup. Each individual queue has its own `ReentrantLock`, so operations on different queue URLs do not block each other.

The per-queue lock protects the multi-step state transitions:

- visible to in-flight during `pull`
- expired in-flight back to visible during `pull`
- in-flight removal during `delete`

This prevents duplicate delivery inside one JVM when multiple consumers call `pull` concurrently.

## Input Rules

- `push` rejects null or blank queue URLs.
- `push` rejects null message bodies.
- `push` rejects negative priorities.
- `pull` returns `null` for null or blank queue URLs.
- `delete` is a no-op for null or blank queue URLs.
- `delete` is a no-op for null, blank, stale, or unknown receipt ids.
- Empty string message bodies are allowed.

## Distributed Limitations

This implementation is intentionally not distributed.

If two service instances run in different JVMs, each has its own independent in-memory queue. A message pushed into one process is invisible to the other. This is correct for an in-memory implementation and should be called out explicitly in review.

Distributed queue semantics belong in a shared backend such as Kafka, Redis, or SQS.

## Tradeoffs And Future Enhancements

Tradeoffs:

- The implementation is optimized for same-JVM use and intentionally does not share state across
  service instances.
- Each queue URL has a lock around multi-step state transitions. This protects correctness while
  allowing different queue URLs to operate independently.
- Delivery remains at-least-once because a pulled message can be redelivered after the visibility
  timeout.

Future enhancements:

- Add a configurable maximum attempt count and dead-letter queue behavior.
- Add queue statistics such as visible count, in-flight count, and redelivery count.
- Add batch pull only if the public API is allowed to evolve.

## Test Coverage

Run instructions live in the root `README.md` so there is one canonical place for executable
commands.

Current count: `InMemoryQueueTest` has 54 tests.

`InMemoryQueueTest` covers:

- original queue behavior
- priority ordering
- FIFO within same priority
- default priority behavior
- visibility timeout and exact timeout boundary
- visibility timeout overflow safety
- priority preservation after redelivery
- FIFO position preservation after redelivery
- attempt count increments
- receipt id uniqueness and rotation on redelivery
- invalid inputs
- empty and unknown queues
- expired receipt handling after visibility timeout
- stale receipt handling
- idempotent delete
- queue URL isolation
- concurrent pull safety
- concurrent producer and consumer safety
