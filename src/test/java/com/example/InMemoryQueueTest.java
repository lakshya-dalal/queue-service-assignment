package com.example;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Before;
import org.junit.Test;

/**
 * Complete test suite for {@link InMemoryQueueService}.
 *
 * <p>Organised into 10 sections:
 * <ol>
 *   <li>Baseline (original contract): push / pull / delete fundamentals
 *   <li>Priority ordering: correctness of priority + FIFO within same priority
 *   <li>Visibility timeout: at-least-once delivery semantics
 *   <li>Timeout and priority interaction: priority order preserved through redelivery
 *   <li>Snapshot correctness: priority and attempts carried on returned Message
 *   <li>Input validation: null, blank, negative, boundary values
 *   <li>Empty / unknown queue edge cases
 *   <li>Delete correctness: permanence, idempotency, stale receipt safety
 *   <li>Queue isolation: separate URLs are independent
 *   <li>Concurrent access: thread safety under concurrent push / pull
 * </ol>
 *
 * <p><b>Clock control</b>: All visibility-timeout tests use {@link TestClockQueueService}, which
 * starts at a deterministic epoch and advances only when explicitly told to. No {@code Thread.sleep}
 * anywhere in this file; every test is deterministic and fast.
 *
 * <p><b>Coverage checklist</b>
 * <ul>
 *   <li>Empty queue pulls return {@code null}.
 *   <li>Default FIFO behavior is preserved.
 *   <li>Higher priority messages are pulled before lower priority messages.
 *   <li>Same-priority messages are pulled FIFO.
 *   <li>Redelivered messages keep their original FIFO position.
 *   <li>Visibility timeout hides in-flight messages and later redelivers them.
 *   <li>Visibility timeout arithmetic cannot overflow into immediate redelivery.
 *   <li>Expired receipts cannot delete messages after timeout.
 *   <li>Stale receipts cannot delete a newer delivery.
 *   <li>Delete is permanent, idempotent, and scoped to one message.
 *   <li>Different queue URLs are isolated.
 *   <li>Concurrent pulls do not duplicate or lose messages.
 *   <li>Concurrent producers and consumers consume every pushed message once.
 *   <li>Invalid inputs are handled consistently.
 * </ul>
 */
public class InMemoryQueueTest {

  private InMemoryQueueService qs;
  private static final String QUEUE_URL = "https://sqs.ap-1.amazonaws.com/007/MyQueue";

  @Before
  public void setup() {
    qs = new InMemoryQueueService();
  }

  // ==========================================================================
  // Deterministic test clock
  // ==========================================================================

  /**
   * Injectable clock that starts at a fixed epoch and never reads wall-clock time. Call
   * {@link #advanceMillis} to simulate the passage of time in tests.
   */
  static class TestClockQueueService extends InMemoryQueueService {
    private long currentTimeMillis = 1_000L; // arbitrary; not real time

    TestClockQueueService() {}

    TestClockQueueService(long currentTimeMillis) {
      this.currentTimeMillis = currentTimeMillis;
    }

    @Override
    long now() {
      return currentTimeMillis;
    }

    void advanceMillis(long deltaMillis) {
      currentTimeMillis += deltaMillis;
    }
  }

  // ==========================================================================
  // 1. Baseline - original contract
  // ==========================================================================

  @Test
  public void testSendMessage() {
    qs.push(QUEUE_URL, "Good message!");
    Message msg = qs.pull(QUEUE_URL);

    assertNotNull(msg);
    assertEquals("Good message!", msg.getBody());
  }

  @Test
  public void testPullMessage() {
    String msgBody = "{ \"name\":\"John\", \"age\":30, \"car\":null }";

    qs.push(QUEUE_URL, msgBody);
    Message msg = qs.pull(QUEUE_URL);

    assertEquals(msgBody, msg.getBody());
    assertNotNull(msg.getReceiptId());
    assertTrue(msg.getReceiptId().length() > 0);
  }

  @Test
  public void testPullEmptyQueue() {
    assertNull(qs.pull(QUEUE_URL));
  }

  @Test
  public void testDoublePull() {
    qs.push(QUEUE_URL, "Message A.");
    qs.pull(QUEUE_URL);              // puts message in-flight (invisible)
    assertNull(qs.pull(QUEUE_URL)); // still invisible; must return null
  }

  @Test
  public void testDeleteMessage() {
    // Deletion must be permanent: message must not reappear even after visibility timeout.
    TestClockQueueService queueService = new TestClockQueueService();

    queueService.push(QUEUE_URL, "{ \"name\":\"John\", \"age\":30, \"car\":null }");
    Message msg = queueService.pull(QUEUE_URL);
    queueService.delete(QUEUE_URL, msg.getReceiptId());

    queueService.advanceMillis(31_000L); // past the 30s visibility timeout
    assertNull("Deleted message must never reappear", queueService.pull(QUEUE_URL));
  }

  @Test
  public void testFIFO3Msgs() {
    String[] msgStrs = {
      "Test msg 1",
      "test msg 2",
      "{\n"
          + "    \"name\":\"John\",\n"
          + "    \"age\":30,\n"
          + "    \"cars\": {\n"
          + "        \"car1\":\"Ford\",\n"
          + "        \"car2\":\"BMW\",\n"
          + "        \"car3\":\"Fiat\"\n"
          + "    }\n"
          + " }"
    };
    qs.push(QUEUE_URL, msgStrs[0]);
    qs.push(QUEUE_URL, msgStrs[1]);
    qs.push(QUEUE_URL, msgStrs[2]);

    assertEquals(msgStrs[0], qs.pull(QUEUE_URL).getBody());
    assertEquals(msgStrs[1], qs.pull(QUEUE_URL).getBody());
    assertEquals(msgStrs[2], qs.pull(QUEUE_URL).getBody());
  }

  @Test
  public void testAckTimeout() {
    TestClockQueueService queueService = new TestClockQueueService();

    queueService.push(QUEUE_URL, "Message A.");
    queueService.pull(QUEUE_URL);                            // in-flight
    assertNull(queueService.pull(QUEUE_URL));               // still invisible

    queueService.advanceMillis(31_000L);                    // timeout expires
    Message msg = queueService.pull(QUEUE_URL);
    assertNotNull(msg);
    assertEquals("Message A.", msg.getBody());
  }

  @Test
  public void testVisibilityTimeoutBoundary() {
    TestClockQueueService queueService = new TestClockQueueService();

    queueService.push(QUEUE_URL, "boundary-message");
    queueService.pull(QUEUE_URL);

    queueService.advanceMillis(29_999L);
    assertNull("Message must stay invisible before the visibility timeout", queueService.pull(QUEUE_URL));

    queueService.advanceMillis(1L);
    Message msg = queueService.pull(QUEUE_URL);
    assertNotNull("Message must become visible exactly when the timeout is reached", msg);
    assertEquals("boundary-message", msg.getBody());
  }

  /** A drained queue must accept new pushes and deliver them correctly. */
  @Test
  public void testQueueCanBeReusedAfterDrain() {
    qs.push(QUEUE_URL, "first");
    Message first = qs.pull(QUEUE_URL);
    qs.delete(QUEUE_URL, first.getReceiptId());
    assertNull("Queue should be empty after delete", qs.pull(QUEUE_URL));

    qs.push(QUEUE_URL, "second");
    Message second = qs.pull(QUEUE_URL);
    assertNotNull(second);
    assertEquals("second", second.getBody());
  }

  // ==========================================================================
  // 2. Priority ordering
  // ==========================================================================

  @Test
  public void testHighPriorityPulledFirst() {
    qs.push(QUEUE_URL, "low priority",  1);
    qs.push(QUEUE_URL, "high priority", 10);

    assertEquals("high priority", qs.pull(QUEUE_URL).getBody());
    assertEquals("low priority",  qs.pull(QUEUE_URL).getBody());
  }

  @Test
  public void testPriorityOrderAndFifoWithinPriority() {
    // FIFO within same priority is guaranteed by the internal sequence counter.
    qs.push(QUEUE_URL, "low",       1);
    qs.push(QUEUE_URL, "highest-1", 5);
    qs.push(QUEUE_URL, "middle",    3);
    qs.push(QUEUE_URL, "highest-2", 5);

    assertEquals("highest-1", qs.pull(QUEUE_URL).getBody()); // priority 5, pushed first
    assertEquals("highest-2", qs.pull(QUEUE_URL).getBody()); // priority 5, pushed second
    assertEquals("middle",    qs.pull(QUEUE_URL).getBody()); // priority 3
    assertEquals("low",       qs.pull(QUEUE_URL).getBody()); // priority 1
  }

  @Test
  public void testMixedPriorityOrder() {
    qs.push(QUEUE_URL, "medium",   5);
    qs.push(QUEUE_URL, "low",      1);
    qs.push(QUEUE_URL, "high",     10);
    qs.push(QUEUE_URL, "medium-2", 5);

    assertEquals("high",     qs.pull(QUEUE_URL).getBody());
    assertEquals("medium",   qs.pull(QUEUE_URL).getBody());
    assertEquals("medium-2", qs.pull(QUEUE_URL).getBody());
    assertEquals("low",      qs.pull(QUEUE_URL).getBody());
  }

  @Test
  public void testDefaultPriorityIsZero() {
    qs.push(QUEUE_URL, "default msg");       // priority 0
    qs.push(QUEUE_URL, "priority msg", 1);   // priority 1

    assertEquals("priority msg", qs.pull(QUEUE_URL).getBody());
    assertEquals("default msg",  qs.pull(QUEUE_URL).getBody());
  }

  @Test
  public void testZeroPriorityIsValid() {
    qs.push(QUEUE_URL, "zero priority msg", 0);

    Message msg = qs.pull(QUEUE_URL);
    assertNotNull(msg);
    assertEquals("zero priority msg", msg.getBody());
    assertEquals(0, msg.getPriority());
  }

  @Test
  public void testPriorityDeleteThenPullNext() {
    qs.push(QUEUE_URL, "low",  1);
    qs.push(QUEUE_URL, "high", 10);

    Message first = qs.pull(QUEUE_URL);
    assertEquals("high", first.getBody());
    qs.delete(QUEUE_URL, first.getReceiptId());

    assertEquals("low", qs.pull(QUEUE_URL).getBody());
  }

  @Test
  public void testLargeBatchPriorityOrdering() {
    int[] priorities = {3, 7, 1, 9, 5, 2, 8, 4, 6, 0};
    for (int p : priorities) {
      qs.push(QUEUE_URL, "msg-" + p, p);
    }

    int last = Integer.MAX_VALUE;
    for (int i = 0; i < priorities.length; i++) {
      Message msg = qs.pull(QUEUE_URL);
      assertNotNull("Expected message at pull #" + i, msg);
      int p = Integer.parseInt(msg.getBody().split("-")[1]);
      assertTrue("Priority must be non-increasing; got " + p + " after " + last, p <= last);
      last = p;
    }
    assertNull("Queue must be empty after all pulls", qs.pull(QUEUE_URL));
  }

  /** Integer.MAX_VALUE is a valid priority and must beat any lower value. */
  @Test
  public void testMaxIntPriorityIsValid() {
    qs.push(QUEUE_URL, "normal",     100);
    qs.push(QUEUE_URL, "ultra-high", Integer.MAX_VALUE);

    assertEquals("ultra-high", qs.pull(QUEUE_URL).getBody());
    assertEquals("normal",     qs.pull(QUEUE_URL).getBody());
  }

  // ==========================================================================
  // 3. Visibility timeout
  // ==========================================================================

  @Test
  public void testInvisibleHighPriorityFallsBackToVisibleLower() {
    qs.push(QUEUE_URL, "high", 10);
    qs.push(QUEUE_URL, "low",  1);

    assertEquals("high", qs.pull(QUEUE_URL).getBody()); // high goes in-flight

    // high is invisible; next pull must return the best visible message
    assertEquals("low", qs.pull(QUEUE_URL).getBody());
  }

  @Test
  public void testHighPriorityReappearsAfterVisibilityTimeout() {
    TestClockQueueService queueService = new TestClockQueueService();
    queueService.push(QUEUE_URL, "high", 10);
    queueService.push(QUEUE_URL, "low",  1);

    queueService.pull(QUEUE_URL); // "high" goes in-flight

    queueService.advanceMillis(31_000L);
    // After timeout "high" is re-queued; it must still beat "low"
    assertEquals("high", queueService.pull(QUEUE_URL).getBody());
  }

  @Test
  public void testPullReturnsNullWhenAllMessagesInvisible() {
    qs.push(QUEUE_URL, "msg1");
    qs.push(QUEUE_URL, "msg2");
    qs.pull(QUEUE_URL);
    qs.pull(QUEUE_URL);

    assertNull("All messages are in-flight; pull must return null", qs.pull(QUEUE_URL));
  }

  @Test
  public void testRedeliveredMessageKeepsOriginalFifoPositionWithinSamePriority() {
    TestClockQueueService queueService = new TestClockQueueService();

    queueService.push(QUEUE_URL, "old", 5);
    assertEquals("old", queueService.pull(QUEUE_URL).getBody());

    queueService.push(QUEUE_URL, "new", 5);
    queueService.advanceMillis(31_000L);

    assertEquals("old", queueService.pull(QUEUE_URL).getBody());
    assertEquals("new", queueService.pull(QUEUE_URL).getBody());
  }

  @Test
  public void testExpiredLowerPriorityDoesNotBeatVisibleHigherPriority() {
    TestClockQueueService queueService = new TestClockQueueService();

    queueService.push(QUEUE_URL, "low", 1);
    assertEquals("low", queueService.pull(QUEUE_URL).getBody());

    queueService.push(QUEUE_URL, "high", 10);
    queueService.advanceMillis(31_000L);

    assertEquals("high", queueService.pull(QUEUE_URL).getBody());
    assertEquals("low", queueService.pull(QUEUE_URL).getBody());
  }

  @Test
  public void testVisibilityTimeoutOverflowDoesNotMakeMessageImmediatelyVisible() {
    TestClockQueueService queueService = new TestClockQueueService(Long.MAX_VALUE - 10L);

    queueService.push(QUEUE_URL, "overflow-safe");
    queueService.pull(QUEUE_URL);

    assertNull("Overflowed timeout must not make message immediately visible",
        queueService.pull(QUEUE_URL));
  }

  // ==========================================================================
  // 4. Timeout and priority interaction
  // ==========================================================================

  /** After both messages timeout, they must be redelivered in their original priority order. */
  @Test
  public void testAckTimeoutRespectsPriority() {
    TestClockQueueService queueService = new TestClockQueueService();

    queueService.push(QUEUE_URL, "low",  1);
    queueService.push(QUEUE_URL, "high", 10);

    assertEquals("high", queueService.pull(QUEUE_URL).getBody());
    assertEquals("low",  queueService.pull(QUEUE_URL).getBody());
    assertNull(queueService.pull(QUEUE_URL)); // both in-flight

    queueService.advanceMillis(31_000L);
    assertEquals("high", queueService.pull(QUEUE_URL).getBody()); // priority preserved on retry
    assertEquals("low",  queueService.pull(QUEUE_URL).getBody());
  }

  /**
   * Attempts must increment on each redelivery, enabling callers to implement dead-letter logic.
   * Receipt ID must change on each redelivery.
   */
  @Test
  public void testRedeliveryAssignsNewReceiptAndIncrementsAttempts() {
    TestClockQueueService queueService = new TestClockQueueService();
    queueService.push(QUEUE_URL, "retry-me", 2);

    Message first = queueService.pull(QUEUE_URL);
    assertNotNull(first);
    assertEquals("Attempt count starts at 1", 1, first.getAttempts());

    queueService.advanceMillis(31_000L);
    Message second = queueService.pull(QUEUE_URL);
    assertNotNull(second);

    assertEquals("retry-me", second.getBody());
    assertEquals("Attempt count increments on redelivery", 2, second.getAttempts());
    assertNotEquals("Re-delivery must assign a fresh receipt ID",
        first.getReceiptId(), second.getReceiptId());
  }

  /** Three consecutive timeouts: attempts must increment to 3. */
  @Test
  public void testAttemptsIncrementCorrectlyAcrossMultipleRedeliveries() {
    TestClockQueueService queueService = new TestClockQueueService();
    queueService.push(QUEUE_URL, "persistent-msg", 1);

    for (int expectedAttempt = 1; expectedAttempt <= 3; expectedAttempt++) {
      Message msg = queueService.pull(QUEUE_URL);
      assertNotNull("Message must be available for attempt " + expectedAttempt, msg);
      assertEquals("attempts must be " + expectedAttempt + " on delivery " + expectedAttempt,
          expectedAttempt, msg.getAttempts());
      queueService.advanceMillis(31_000L); // let it expire for the next iteration
    }
  }

  // ==========================================================================
  // 5. Snapshot correctness
  // ==========================================================================

  @Test
  public void testPulledMessageHasCorrectPriority() {
    qs.push(QUEUE_URL, "msg", 7);
    assertEquals(7, qs.pull(QUEUE_URL).getPriority());
  }

  @Test
  public void testReceiptIdIsNonNullAfterPull() {
    qs.push(QUEUE_URL, "msg");
    Message msg = qs.pull(QUEUE_URL);

    assertNotNull(msg.getReceiptId());
    assertTrue(msg.getReceiptId().length() > 0);
  }

  @Test
  public void testReceiptIdsAreUniqueAcrossDeliveries() {
    qs.push(QUEUE_URL, "msg1");
    qs.push(QUEUE_URL, "msg2");

    assertNotEquals("Each delivery must produce a unique receipt ID",
        qs.pull(QUEUE_URL).getReceiptId(),
        qs.pull(QUEUE_URL).getReceiptId());
  }

  // ==========================================================================
  // 6. Input validation - null, blank, negative, boundary values
  // ==========================================================================

  @Test(expected = IllegalArgumentException.class)
  public void testNullQueueUrlOnPushThrows() {
    qs.push(null, "body", 1);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBlankQueueUrlOnPushThrows() {
    qs.push("   ", "body", 1);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNullMsgBodyOnPushThrows() {
    qs.push(QUEUE_URL, null, 0);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNegativePriorityOnPushThrows() {
    qs.push(QUEUE_URL, "msg", -1);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testMinValuePriorityThrows() {
    qs.push(QUEUE_URL, "msg", Integer.MIN_VALUE);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNegativePriorityOnConstructorThrows() {
    new Message("body", -5);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNegativeAttemptsOnConstructorThrows() {
    new Message("body", null, 0, -1);
  }

  @Test
  public void testNullQueueUrlOnPullReturnsNull() {
    assertNull(qs.pull(null));
  }

  @Test
  public void testBlankQueueUrlOnPullReturnsNull() {
    assertNull(qs.pull("   "));
  }

  /** An empty string is a valid message body; it is accepted and round-trips correctly. */
  @Test
  public void testEmptyBodyIsValidAndPreserved() {
    qs.push(QUEUE_URL, "");
    Message msg = qs.pull(QUEUE_URL);

    assertNotNull(msg);
    assertEquals("", msg.getBody());
  }

  // ==========================================================================
  // 7. Empty / unknown queue edge cases
  // ==========================================================================

  @Test
  public void testPullFromNeverUsedQueueUrl() {
    assertNull(qs.pull("https://sqs.ap-1.amazonaws.com/007/NonExistentQueue"));
  }

  @Test
  public void testPullFromQueueAfterAllMessagesDeleted() {
    qs.push(QUEUE_URL, "only message");
    Message msg = qs.pull(QUEUE_URL);
    qs.delete(QUEUE_URL, msg.getReceiptId());

    assertNull(qs.pull(QUEUE_URL));
  }

  // ==========================================================================
  // 8. Delete correctness - permanence, idempotency, stale receipt safety
  // ==========================================================================

  @Test
  public void testDeleteFromNonExistentQueueDoesNotThrow() {
    qs.delete("https://sqs.ap-1.amazonaws.com/007/Ghost", "any-receipt");
  }

  @Test
  public void testNullQueueUrlOnDeleteDoesNotThrow() {
    qs.delete(null, "any-receipt"); // must silently return
  }

  @Test
  public void testNullReceiptIdOnDeleteDoesNotThrow() {
    qs.push(QUEUE_URL, "msg");
    qs.pull(QUEUE_URL);
    qs.delete(QUEUE_URL, null); // must not throw
  }

  @Test
  public void testBlankReceiptIdOnDeleteDoesNotThrow() {
    qs.push(QUEUE_URL, "msg");
    qs.pull(QUEUE_URL);
    qs.delete(QUEUE_URL, "   "); // blank receipt; must silently return
  }

  @Test
  public void testDeleteWithWrongReceiptIdLeavesMessageForRedelivery() {
    TestClockQueueService queueService = new TestClockQueueService();
    queueService.push(QUEUE_URL, "real-message", 4);
    queueService.pull(QUEUE_URL); // in-flight

    queueService.delete(QUEUE_URL, "completely-wrong-receipt"); // no-op

    queueService.advanceMillis(31_000L);
    Message reappeared = queueService.pull(QUEUE_URL);
    assertNotNull("Message must reappear after timeout when wrong receipt was given", reappeared);
    assertEquals("real-message", reappeared.getBody());
  }

  /**
   * Calling delete twice with the same receipt must be safe.
   * The second call is a no-op because the message is already gone.
   */
  @Test
  public void testDoubleDeleteIsSafelyIdempotent() {
    qs.push(QUEUE_URL, "msg");
    Message msg = qs.pull(QUEUE_URL);
    String receipt = msg.getReceiptId();

    qs.delete(QUEUE_URL, receipt); // first delete removes from inflight
    qs.delete(QUEUE_URL, receipt); // second delete must be a no-op, not throw

    assertNull("Message must not reappear after being deleted", qs.pull(QUEUE_URL));
  }

  /**
   * After a visibility timeout expires, a second consumer re-pulls the message (new receipt).
   * The original consumer's stale receipt must then be a no-op; the second consumer's
   * in-flight delivery must survive unaffected.
   *
   * Scenario: Consumer A crashes, Consumer B takes over. Consumer A recovers and tries
   * to acknowledge; its receipt is now stale and must have zero effect.
   */
  @Test
  public void testStaleReceiptAfterRedeliveryIsNoop() {
    TestClockQueueService queueService = new TestClockQueueService();
    queueService.push(QUEUE_URL, "msg");

    // Consumer A gets the first delivery
    String staleReceiptId = queueService.pull(QUEUE_URL).getReceiptId();

    // Timeout expires and Consumer B picks up the re-queued message (new receipt)
    queueService.advanceMillis(31_000L);
    Message consumerBDelivery = queueService.pull(QUEUE_URL);
    assertNotNull(consumerBDelivery);
    assertNotEquals("Consumer B must get a fresh receipt", staleReceiptId,
        consumerBDelivery.getReceiptId());

    // Consumer A (late recovery) deletes with its old receipt; must be a no-op
    queueService.delete(QUEUE_URL, staleReceiptId);

    // Consumer B's delivery is untouched; let it timeout and verify re-delivery
    queueService.advanceMillis(31_000L);
    Message redelivered = queueService.pull(QUEUE_URL);
    assertNotNull("Consumer B's message must not be affected by Consumer A's stale delete",
        redelivered);
    assertEquals("msg", redelivered.getBody());
  }

  @Test
  public void testExpiredReceiptCannotDeleteBeforeRedelivery() {
    TestClockQueueService queueService = new TestClockQueueService();
    queueService.push(QUEUE_URL, "msg");

    String expiredReceiptId = queueService.pull(QUEUE_URL).getReceiptId();
    queueService.advanceMillis(31_000L);

    queueService.delete(QUEUE_URL, expiredReceiptId);

    Message redelivered = queueService.pull(QUEUE_URL);
    assertNotNull("Expired receipt must not delete the message", redelivered);
    assertEquals("msg", redelivered.getBody());
    assertNotEquals(expiredReceiptId, redelivered.getReceiptId());
  }

  @Test
  public void testDeleteDoesNotAffectOtherMessages() {
    TestClockQueueService queueService = new TestClockQueueService();
    queueService.push(QUEUE_URL, "msg1");
    queueService.push(QUEUE_URL, "msg2");
    queueService.push(QUEUE_URL, "msg3");

    Message m1 = queueService.pull(QUEUE_URL);
    Message m2 = queueService.pull(QUEUE_URL);
    Message m3 = queueService.pull(QUEUE_URL);

    queueService.delete(QUEUE_URL, m2.getReceiptId()); // delete only the middle message

    queueService.advanceMillis(31_000L); // m1 and m3 timeouts expire; m2 is permanently deleted

    int redelivered = 0;
    while (queueService.pull(QUEUE_URL) != null) redelivered++;
    assertEquals("Only msg1 and msg3 should reappear after deleting msg2", 2, redelivered);
  }

  // ==========================================================================
  // 9. Queue isolation
  // ==========================================================================

  @Test
  public void testQueueIsolationAcrossUrls() {
    String queueA = "https://sqs.ap-1.amazonaws.com/007/QueueA";
    String queueB = "https://sqs.ap-1.amazonaws.com/007/QueueB";

    qs.push(queueA, "A-message", 5);
    qs.push(queueB, "B-message", 10);

    assertEquals("B-message", qs.pull(queueB).getBody());
    assertEquals("A-message", qs.pull(queueA).getBody());
    assertNull(qs.pull(queueA));
    assertNull(qs.pull(queueB));
  }

  @Test
  public void testPushToMultipleQueuesIndependently() {
    String queueA = "https://sqs.ap-1.amazonaws.com/007/QueueA";
    String queueB = "https://sqs.ap-1.amazonaws.com/007/QueueB";

    qs.push(queueA, "A1");
    qs.push(queueA, "A2");
    qs.push(queueB, "B1");

    assertEquals("A1", qs.pull(queueA).getBody());
    assertEquals("B1", qs.pull(queueB).getBody());
    assertEquals("A2", qs.pull(queueA).getBody());
    assertNull(qs.pull(queueB));
  }

  // ==========================================================================
  // 10. Concurrent access - validates the ReentrantLock correctness
  // ==========================================================================

  /**
   * 10 threads call pull() simultaneously on a 50-message queue.
   * Every message body must appear in exactly one thread's result: no duplicates, no losses.
   */
  @Test
  public void testConcurrentPullsNoDuplicateDelivery() throws InterruptedException {
    final int msgCount    = 50;
    final int threadCount = 10;

    for (int i = 0; i < msgCount; i++) {
      qs.push(QUEUE_URL, "msg-" + i, i % 5);
    }

    Set<String> delivered = ConcurrentHashMap.newKeySet();
    AtomicInteger duplicates = new AtomicInteger(0);
    CountDownLatch startGun = new CountDownLatch(1);
    CountDownLatch done     = new CountDownLatch(threadCount);

    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    for (int t = 0; t < threadCount; t++) {
      executor.submit(() -> {
        try {
          startGun.await();
          Message msg;
          while ((msg = qs.pull(QUEUE_URL)) != null) {
            if (!delivered.add(msg.getBody())) duplicates.incrementAndGet();
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        } finally {
          done.countDown();
        }
      });
    }

    startGun.countDown();
    assertTrue("Threads did not finish in time", done.await(10, TimeUnit.SECONDS));
    executor.shutdownNow();

    assertEquals("No message should be delivered more than once", 0, duplicates.get());
    assertEquals("All messages must be delivered", msgCount, delivered.size());
  }

  /**
   * 8 producer threads and 8 consumer threads run concurrently against the same queue.
   * Every pushed message must be consumed exactly once: no duplicates, no losses.
   * Uses {@link Future#get} so exceptions thrown by worker threads surface in the test result.
   */
  @Test
  public void testConcurrentPushAndPull() throws Exception {
    final int totalMessages = 400;
    final int workerCount   = 8;
    final int perProducer   = totalMessages / workerCount; // 50 messages per producer

    Set<String> consumed = ConcurrentHashMap.newKeySet();
    AtomicInteger consumedCount = new AtomicInteger(0);
    CountDownLatch startSignal  = new CountDownLatch(1);
    List<Future<?>> workers     = new ArrayList<>();
    ExecutorService pool        = Executors.newFixedThreadPool(workerCount * 2);

    // Producers
    for (int p = 0; p < workerCount; p++) {
      final int id = p;
      workers.add(pool.submit(() -> {
        try {
          startSignal.await();
          for (int i = 0; i < perProducer; i++) {
            qs.push(QUEUE_URL, "p" + id + "-" + i, id % 7);
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }));
    }

    // Consumers: each loops until all messages consumed globally
    for (int c = 0; c < workerCount; c++) {
      workers.add(pool.submit(() -> {
        try {
          startSignal.await();
          while (consumedCount.get() < totalMessages) {
            Message msg = qs.pull(QUEUE_URL);
            if (msg == null) {
              Thread.yield();
              continue;
            }
            if (consumed.add(msg.getBody())) consumedCount.incrementAndGet();
            qs.delete(QUEUE_URL, msg.getReceiptId());
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }));
    }

    startSignal.countDown();
    for (Future<?> w : workers) {
      w.get(10, TimeUnit.SECONDS); // propagates exceptions from worker threads
    }
    pool.shutdown();
    assertTrue(pool.awaitTermination(2, TimeUnit.SECONDS));

    assertEquals("All messages must be consumed exactly once", totalMessages, consumedCount.get());
    assertEquals("No message should be delivered more than once", totalMessages, consumed.size());
    assertNull("Queue must be empty when done", qs.pull(QUEUE_URL));
  }
}
