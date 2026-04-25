package com.example;

import java.io.IOException;
import java.io.InputStream;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Properties;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe, single-JVM priority queue implementation.
 *
 * <p>Each queue URL is managed by an isolated {@link PriorityQueueState} that holds three
 * structures:
 *
 * <ul>
 *   <li>{@code visibleEntries}: {@link TreeSet} ordered by priority descending, then sequence
 *       ascending.
 *       {@code pollFirst()} always yields the highest-priority message in O(log N).
 *   <li>{@code invisibleEntries}: {@link TreeSet} ordered by earliest-expiry-first. Re-queuing
 *       expired in-flight messages is O(K_expired) because the scan stops at the first non-expired
 *       entry, so fully healthy in-flight queues pay zero iteration cost.
 *   <li>{@code inflightByReceiptId}: {@link HashMap} for O(1) acknowledgement by receipt handle.
 * </ul>
 *
 * <p><b>Complexity</b>
 * <ul>
 *   <li>{@code push()}: O(log N), lock required because TreeSet is not thread-safe.
 *   <li>{@code pull()}: O(K_expired * log N) re-queue + O(log N) poll.
 *   <li>{@code delete()}: O(1) HashMap + O(log K) TreeSet remove.
 * </ul>
 *
 * <p><b>Lock scope</b>: a {@link ReentrantLock} per queue URL. Distinct queue URLs never contend.
 *
 * <p><b>Distributed scope</b>: locking is JVM-level only. Cross-server atomicity requires a shared
 * backend such as Redis, Kafka, or SQS.
 */
public class InMemoryQueueService implements QueueService {

  private static final int DEFAULT_PRIORITY = 0;

  private final Map<String, PriorityQueueState> queues = new ConcurrentHashMap<>();
  private final long visibilityTimeoutMillis;

  InMemoryQueueService() {
    Properties props = new Properties();
    try (InputStream in = getClass().getClassLoader().getResourceAsStream("config.properties")) {
      if (in != null) props.load(in);
    } catch (IOException e) {
      e.printStackTrace();
    }
    this.visibilityTimeoutMillis = parseVisibilityTimeoutMillis(props);
  }

  // ---------------------------------------------------------------------------
  // QueueService interface
  // ---------------------------------------------------------------------------

  @Override
  public void push(String queueUrl, String msgBody) {
    push(queueUrl, msgBody, DEFAULT_PRIORITY);
  }

  /** Priority overload: higher number = served first; default priority is 0. */
  public void push(String queueUrl, String msgBody, int priority) {
    requireValidQueueUrl(queueUrl);
    if (msgBody == null) throw new IllegalArgumentException("msgBody must not be null");
    Message.validatePriority(priority);
    queues.computeIfAbsent(queueUrl, k -> new PriorityQueueState()).push(msgBody, priority);
  }

  @Override
  public Message pull(String queueUrl) {
    if (queueUrl == null || queueUrl.isBlank()) return null;
    PriorityQueueState state = queues.get(queueUrl);
    return state == null ? null : state.pull(now(), visibilityTimeoutMillis);
  }

  @Override
  public void delete(String queueUrl, String receiptId) {
    if (queueUrl == null || queueUrl.isBlank() || receiptId == null || receiptId.isBlank()) return;
    PriorityQueueState state = queues.get(queueUrl);
    if (state != null) state.delete(receiptId, now());
  }

  /** Returns the current time in milliseconds. Override in tests for deterministic clocks. */
  long now() {
    return System.currentTimeMillis();
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  private static long parseVisibilityTimeoutMillis(Properties props) {
    try {
      long seconds = Long.parseLong(props.getProperty("visibilityTimeout", "30"));
      return seconds > 0 ? Math.multiplyExact(seconds, 1000L) : 30_000L;
    } catch (ArithmeticException | NumberFormatException e) {
      return 30_000L;
    }
  }

  private static void requireValidQueueUrl(String queueUrl) {
    if (queueUrl == null || queueUrl.isBlank())
      throw new IllegalArgumentException("queueUrl must not be null or blank");
  }

  // ---------------------------------------------------------------------------
  // Per-queue state - encapsulates all data structures and the lock.
  // ---------------------------------------------------------------------------

  private static final class PriorityQueueState {

    // Higher priority first; ties broken by insertion sequence (FIFO).
    private static final Comparator<QueueEntry> VISIBLE_ORDER =
        Comparator.comparingInt((QueueEntry e) -> e.priority)
            .reversed()
            .thenComparingLong(e -> e.sequence);

    // Earliest-expiring in-flight messages first; allows early-exit expiry scan.
    private static final Comparator<QueueEntry> INVISIBLE_ORDER =
        Comparator.comparingLong((QueueEntry e) -> e.visibleFromMillis)
            .thenComparingLong(e -> e.sequence);

    private final NavigableSet<QueueEntry> visibleEntries   = new TreeSet<>(VISIBLE_ORDER);
    private final NavigableSet<QueueEntry> invisibleEntries = new TreeSet<>(INVISIBLE_ORDER);
    private final Map<String, QueueEntry>  inflightByReceiptId = new HashMap<>();
    private final ReentrantLock lock = new ReentrantLock();
    private long nextSequence = 0L;

    void push(String body, int priority) {
      lock.lock();
      try {
        visibleEntries.add(new QueueEntry(body, priority, nextSequence++));
      } finally {
        lock.unlock();
      }
    }

    Message pull(long now, long visibilityTimeoutMillis) {
      lock.lock();
      try {
        moveExpiredEntriesToVisible(now);

        QueueEntry entry = visibleEntries.pollFirst();
        if (entry == null) return null;

        String receiptId = generateReceiptId();
        entry.receiptId = receiptId;
        entry.attempts++;
        entry.visibleFromMillis = visibleFrom(now, visibilityTimeoutMillis);

        inflightByReceiptId.put(receiptId, entry);
        invisibleEntries.add(entry);

        return new Message(entry.body, receiptId, entry.priority, entry.attempts);
      } finally {
        lock.unlock();
      }
    }

    private String generateReceiptId() {
      String receiptId;
      do {
        receiptId = UUID.randomUUID().toString();
      } while (inflightByReceiptId.containsKey(receiptId));
      return receiptId;
    }

    private long visibleFrom(long now, long visibilityTimeoutMillis) {
      try {
        return Math.addExact(now, visibilityTimeoutMillis);
      } catch (ArithmeticException ex) {
        return Long.MAX_VALUE;
      }
    }

    void delete(String receiptId, long now) {
      lock.lock();
      try {
        moveExpiredEntriesToVisible(now);

        QueueEntry entry = inflightByReceiptId.remove(receiptId);
        if (entry == null) return;
        invisibleEntries.remove(entry);
        entry.receiptId = null;
      } finally {
        lock.unlock();
      }
    }

    /**
     * Moves expired in-flight entries back to the visible set for redelivery.
     *
     * <p>{@code invisibleEntries} is sorted by {@code visibleFromMillis} ascending, so the scan
     * stops as soon as the earliest-expiring entry has not yet expired: O(K_expired * log N)
     * rather than O(K_all * log N).
     *
     * <p>Must be called while holding the lock.
     */
    private void moveExpiredEntriesToVisible(long now) {
      while (!invisibleEntries.isEmpty()) {
        QueueEntry earliest = invisibleEntries.first();
        if (earliest.visibleFromMillis > now) return; // all remaining entries expire later

        invisibleEntries.pollFirst();
        if (earliest.receiptId != null) {
          // Remove from inflight index so stale receipt handles are invalidated.
          inflightByReceiptId.remove(earliest.receiptId, earliest);
          earliest.receiptId = null;
        }
        visibleEntries.add(earliest);
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Internal per-message tracking - deliberately separate from the public Message API.
  // ---------------------------------------------------------------------------

  private static final class QueueEntry {
    final String body;
    final int    priority;
    final long   sequence;         // monotonically increasing; guarantees stable FIFO ordering
    int    attempts;
    long   visibleFromMillis;      // epoch-ms at which this entry becomes re-deliverable
    String receiptId;              // null when visible; non-null while in-flight

    QueueEntry(String body, int priority, long sequence) {
      this.body     = body;
      this.priority = priority;
      this.sequence = sequence;
    }
  }
}
