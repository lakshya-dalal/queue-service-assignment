package com.example;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.example.upstash.RedisScriptExecutor;
import com.example.upstash.UpstashRedisConstants;
import com.example.upstash.UpstashRedisJson;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.Test;

/** Tests for the distributed Upstash Redis queue implementation. */
public class UpstashRedisQueueServiceTest {

  private static final String QUEUE_URL = "https://queue.example.com/account/orders";

  @Test
  public void pullEmptyQueueReturnsNull() {
    UpstashRedisQueueService qs =
        new UpstashRedisQueueService(new FakeRedisScriptExecutor(new TestClock()), 30_000L, "test");

    assertNull(qs.pull(QUEUE_URL));
  }

  @Test
  public void pushPullDeleteWorks() {
    TestClock clock = new TestClock();
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(clock);
    UpstashRedisQueueService qs = new UpstashRedisQueueService(redis, 30_000L, "test");

    qs.push(QUEUE_URL, "hello");
    Message msg = qs.pull(QUEUE_URL);

    assertNotNull(msg);
    assertEquals("hello", msg.getBody());
    assertEquals(0, msg.getPriority());
    assertEquals(1, msg.getAttempts());

    qs.delete(QUEUE_URL, msg.getReceiptId());
    clock.advance(31_000L);
    assertNull(qs.pull(QUEUE_URL));
  }

  @Test
  public void higherPriorityIsPulledFirstAndSamePriorityIsFifo() {
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(new TestClock());
    UpstashRedisQueueService qs = new UpstashRedisQueueService(redis, 30_000L, "test");

    qs.push(QUEUE_URL, "low", 1);
    qs.push(QUEUE_URL, "high-1", 9);
    qs.push(QUEUE_URL, "middle", 4);
    qs.push(QUEUE_URL, "high-2", 9);

    assertEquals("high-1", qs.pull(QUEUE_URL).getBody());
    assertEquals("high-2", qs.pull(QUEUE_URL).getBody());
    assertEquals("middle", qs.pull(QUEUE_URL).getBody());
    assertEquals("low", qs.pull(QUEUE_URL).getBody());
  }

  @Test
  public void redisPriorityOrderMatchesInMemoryPriorityOrder() {
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(new TestClock());
    UpstashRedisQueueService redisQueue = new UpstashRedisQueueService(redis, 30_000L, "test");
    InMemoryQueueService inMemoryQueue = new InMemoryQueueService();

    redisQueue.push(QUEUE_URL, "normal-1", 0);
    inMemoryQueue.push(QUEUE_URL, "normal-1", 0);
    redisQueue.push(QUEUE_URL, "urgent-1", 10);
    inMemoryQueue.push(QUEUE_URL, "urgent-1", 10);
    redisQueue.push(QUEUE_URL, "normal-2", 0);
    inMemoryQueue.push(QUEUE_URL, "normal-2", 0);
    redisQueue.push(QUEUE_URL, "urgent-2", 10);
    inMemoryQueue.push(QUEUE_URL, "urgent-2", 10);

    for (int i = 0; i < 4; i++) {
      Message redisMessage = redisQueue.pull(QUEUE_URL);
      Message inMemoryMessage = inMemoryQueue.pull(QUEUE_URL);
      assertEquals(inMemoryMessage.getBody(), redisMessage.getBody());
      assertEquals(inMemoryMessage.getPriority(), redisMessage.getPriority());
    }
  }

  @Test
  public void visibilityTimeoutRedeliversWithNewReceiptAndIncrementedAttempts() {
    TestClock clock = new TestClock();
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(clock);
    UpstashRedisQueueService qs = new UpstashRedisQueueService(redis, 30_000L, "test");

    qs.push(QUEUE_URL, "retry-me", 5);
    Message first = qs.pull(QUEUE_URL);
    assertNull(qs.pull(QUEUE_URL));

    clock.advance(30_000L);
    Message second = qs.pull(QUEUE_URL);

    assertEquals("retry-me", second.getBody());
    assertEquals(5, second.getPriority());
    assertEquals(2, second.getAttempts());
    assertNotEquals(first.getReceiptId(), second.getReceiptId());
  }

  @Test
  public void redeliveredMessageKeepsOriginalFifoPositionWithinSamePriority() {
    TestClock clock = new TestClock();
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(clock);
    UpstashRedisQueueService qs = new UpstashRedisQueueService(redis, 30_000L, "test");

    qs.push(QUEUE_URL, "first", 5);
    qs.push(QUEUE_URL, "second", 5);

    Message first = qs.pull(QUEUE_URL);
    qs.push(QUEUE_URL, "third", 5);
    clock.advance(31_000L);

    Message redelivered = qs.pull(QUEUE_URL);
    Message second = qs.pull(QUEUE_URL);
    Message third = qs.pull(QUEUE_URL);

    assertEquals("first", first.getBody());
    assertEquals("first", redelivered.getBody());
    assertEquals("second", second.getBody());
    assertEquals("third", third.getBody());
  }

  @Test
  public void staleReceiptCannotDeleteRedeliveredMessage() {
    TestClock clock = new TestClock();
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(clock);
    UpstashRedisQueueService qs = new UpstashRedisQueueService(redis, 30_000L, "test");

    qs.push(QUEUE_URL, "work");
    Message first = qs.pull(QUEUE_URL);
    clock.advance(31_000L);
    Message second = qs.pull(QUEUE_URL);

    qs.delete(QUEUE_URL, first.getReceiptId());
    qs.delete(QUEUE_URL, second.getReceiptId());
    clock.advance(31_000L);

    assertNull(qs.pull(QUEUE_URL));
  }

  @Test
  public void expiredReceiptCannotDeleteBeforeRedelivery() {
    TestClock clock = new TestClock();
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(clock);
    UpstashRedisQueueService qs = new UpstashRedisQueueService(redis, 30_000L, "test");

    qs.push(QUEUE_URL, "work");
    Message first = qs.pull(QUEUE_URL);

    clock.advance(31_000L);
    qs.delete(QUEUE_URL, first.getReceiptId());

    Message redelivered = qs.pull(QUEUE_URL);
    assertEquals("work", redelivered.getBody());
    assertEquals(2, redelivered.getAttempts());
    assertNotEquals(first.getReceiptId(), redelivered.getReceiptId());
  }

  @Test
  public void concurrentPullsAcrossServiceInstancesDoNotDuplicateDelivery() throws Exception {
    TestClock clock = new TestClock();
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(clock);
    UpstashRedisQueueService podA = new UpstashRedisQueueService(redis, 30_000L, "test");
    UpstashRedisQueueService podB = new UpstashRedisQueueService(redis, 30_000L, "test");

    for (int i = 0; i < 50; i++) podA.push(QUEUE_URL, "msg-" + i);

    ExecutorService executor = Executors.newFixedThreadPool(8);
    CountDownLatch start = new CountDownLatch(1);
    Set<String> bodies = ConcurrentHashMap.newKeySet();
    List<java.util.concurrent.Future<?>> futures = new ArrayList<>();

    for (int i = 0; i < 8; i++) {
      UpstashRedisQueueService service = i % 2 == 0 ? podA : podB;
      futures.add(
          executor.submit(
              () -> {
                start.await();
                Message msg;
                while ((msg = service.pull(QUEUE_URL)) != null) {
                  assertTrue("Duplicate body pulled: " + msg.getBody(), bodies.add(msg.getBody()));
                }
                return null;
              }));
    }

    start.countDown();
    for (java.util.concurrent.Future<?> future : futures) future.get(5, TimeUnit.SECONDS);
    executor.shutdownNow();

    assertEquals(50, bodies.size());
  }

  @Test(expected = IllegalArgumentException.class)
  public void pushRejectsNegativePriority() {
    UpstashRedisQueueService qs =
        new UpstashRedisQueueService(new FakeRedisScriptExecutor(new TestClock()), 30_000L, "test");
    qs.push(QUEUE_URL, "bad", -1);
  }

  @Test
  public void redisScriptKeyOrderMatchesLuaExpectations() {
    CapturingRedisScriptExecutor redis = new CapturingRedisScriptExecutor();
    UpstashRedisQueueService qs = new UpstashRedisQueueService(redis, 30_000L, "test");

    qs.push(QUEUE_URL, "body", 3);

    assertTrue(redis.keys.get(0).endsWith(":seq"));
    assertTrue(redis.keys.get(1).endsWith(":visible"));
    assertTrue(redis.keys.get(2).endsWith(":body"));
    assertTrue(redis.keys.get(3).endsWith(":priority"));
    assertTrue(redis.keys.get(4).endsWith(":attempts"));
  }

  @Test
  public void jsonCommandAndUpstashResponseParsingHandleEscapedMessageBodies() {
    String command =
        UpstashRedisJson.writeArray(List.of("EVAL", "return 1", 1, "key-a", "arg-a"));
    assertEquals("[\"EVAL\",\"return 1\",1,\"key-a\",\"arg-a\"]", command);

    Object result =
        UpstashRedisJson.parseUpstashResult(
            "{\"result\":[\"body\\nwith quote \\\"x\\\"\",\"receipt-1\",\"7\",2]}");

    assertEquals("body\nwith quote \"x\"", ((List<?>) result).get(0));
    assertEquals("receipt-1", ((List<?>) result).get(1));
    assertEquals("7", ((List<?>) result).get(2));
    assertEquals(2L, ((List<?>) result).get(3));
  }

  @Test(expected = IllegalArgumentException.class)
  public void pushRejectsBlankQueueUrl() {
    UpstashRedisQueueService qs =
        new UpstashRedisQueueService(new FakeRedisScriptExecutor(new TestClock()), 30_000L, "test");
    qs.push("   ", "body");
  }

  @Test(expected = IllegalArgumentException.class)
  public void pushRejectsNullBody() {
    UpstashRedisQueueService qs =
        new UpstashRedisQueueService(new FakeRedisScriptExecutor(new TestClock()), 30_000L, "test");
    qs.push(QUEUE_URL, null);
  }

  @Test
  public void blankPullAndDeleteAreNoOps() {
    UpstashRedisQueueService qs =
        new UpstashRedisQueueService(new FakeRedisScriptExecutor(new TestClock()), 30_000L, "test");

    assertNull(qs.pull(null));
    assertNull(qs.pull(" "));
    qs.delete(null, "receipt");
    qs.delete(" ", "receipt");
    qs.delete(QUEUE_URL, null);
    qs.delete(QUEUE_URL, " ");
  }

  @Test
  public void pushAllowsEmptyMessageBody() {
    UpstashRedisQueueService qs =
        new UpstashRedisQueueService(new FakeRedisScriptExecutor(new TestClock()), 30_000L, "test");

    qs.push(QUEUE_URL, "");

    Message msg = qs.pull(QUEUE_URL);
    assertNotNull(msg);
    assertEquals("", msg.getBody());
    assertEquals(0, msg.getPriority());
  }

  @Test
  public void queueUrlsAreIsolated() {
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(new TestClock());
    UpstashRedisQueueService qs = new UpstashRedisQueueService(redis, 30_000L, "test");

    qs.push("https://queue.example.com/account/orders-a", "a");
    qs.push("https://queue.example.com/account/orders-b", "b");

    assertEquals("a", qs.pull("https://queue.example.com/account/orders-a").getBody());
    assertEquals("b", qs.pull("https://queue.example.com/account/orders-b").getBody());
  }

  @Test
  public void namespacesAreIsolated() {
    TestClock clock = new TestClock();
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(clock);
    UpstashRedisQueueService left = new UpstashRedisQueueService(redis, 30_000L, "left");
    UpstashRedisQueueService right = new UpstashRedisQueueService(redis, 30_000L, "right");

    left.push(QUEUE_URL, "left-only");

    assertEquals("left-only", left.pull(QUEUE_URL).getBody());
    assertNull(right.pull(QUEUE_URL));
  }

  @Test
  public void expiredLowerPriorityMessageDoesNotBeatVisibleHigherPriority() {
    TestClock clock = new TestClock();
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(clock);
    UpstashRedisQueueService qs = new UpstashRedisQueueService(redis, 30_000L, "test");

    qs.push(QUEUE_URL, "low", 1);
    Message low = qs.pull(QUEUE_URL);
    qs.push(QUEUE_URL, "high", 10);

    clock.advance(31_000L);

    Message first = qs.pull(QUEUE_URL);
    Message second = qs.pull(QUEUE_URL);

    assertEquals("high", first.getBody());
    assertEquals("low", second.getBody());
    assertNotEquals(low.getReceiptId(), second.getReceiptId());
  }

  @Test
  public void wrongAndDoubleDeleteAreNoOps() {
    TestClock clock = new TestClock();
    FakeRedisScriptExecutor redis = new FakeRedisScriptExecutor(clock);
    UpstashRedisQueueService qs = new UpstashRedisQueueService(redis, 30_000L, "test");

    qs.push(QUEUE_URL, "hello");
    Message msg = qs.pull(QUEUE_URL);

    qs.delete(QUEUE_URL, "wrong-receipt");
    qs.delete(QUEUE_URL, msg.getReceiptId());
    qs.delete(QUEUE_URL, msg.getReceiptId());

    clock.advance(31_000L);
    assertNull(qs.pull(QUEUE_URL));
  }

  @Test
  public void redisSpecificVisibilityTimeoutOverridesSharedDefault() throws Exception {
    Properties props = new Properties();
    props.setProperty(UpstashRedisConstants.PROP_VISIBILITY_TIMEOUT, "30");
    props.setProperty(UpstashRedisConstants.PROP_VISIBILITY_TIMEOUT_SECONDS, "10");

    java.lang.reflect.Method method =
        UpstashRedisQueueService.class.getDeclaredMethod(
            "parseVisibilityTimeoutMillis", Properties.class);
    method.setAccessible(true);

    assertEquals(10_000L, ((Long) method.invoke(null, props)).longValue());
  }

  @Test
  public void sharedVisibilityTimeoutIsUsedWhenRedisSpecificValueIsMissing() throws Exception {
    Properties props = new Properties();
    props.setProperty(UpstashRedisConstants.PROP_VISIBILITY_TIMEOUT, "12");

    java.lang.reflect.Method method =
        UpstashRedisQueueService.class.getDeclaredMethod(
            "parseVisibilityTimeoutMillis", Properties.class);
    method.setAccessible(true);

    assertEquals(12_000L, ((Long) method.invoke(null, props)).longValue());
  }

  @Test
  public void invalidVisibilityTimeoutFallsBackToDefault() throws Exception {
    Properties props = new Properties();
    props.setProperty(UpstashRedisConstants.PROP_VISIBILITY_TIMEOUT_SECONDS, "-1");

    java.lang.reflect.Method method =
        UpstashRedisQueueService.class.getDeclaredMethod(
            "parseVisibilityTimeoutMillis", Properties.class);
    method.setAccessible(true);

    assertEquals(
        UpstashRedisConstants.DEFAULT_VISIBILITY_TIMEOUT_MILLIS,
        ((Long) method.invoke(null, props)).longValue());
  }

  @Test
  public void blankNamespaceFallsBackToDefaultNamespace() {
    CapturingRedisScriptExecutor redis = new CapturingRedisScriptExecutor();
    UpstashRedisQueueService qs = new UpstashRedisQueueService(redis, 30_000L, "   ");

    qs.push(QUEUE_URL, "body");

    assertTrue(redis.keys.get(0).startsWith(UpstashRedisConstants.DEFAULT_NAMESPACE + ":queue:"));
  }

  @Test
  public void nonPositiveVisibilityTimeoutFallsBackToDefaultInConstructor() {
    UpstashRedisQueueService qs =
        new UpstashRedisQueueService(
            new FakeRedisScriptExecutor(new TestClock()), 0L, "test");

    assertEquals(UpstashRedisConstants.DEFAULT_VISIBILITY_TIMEOUT_MILLIS, qs.visibilityTimeoutMillis());
  }

  @Test(expected = IllegalStateException.class)
  public void pullRejectsUnexpectedRedisResultShape() {
    UpstashRedisQueueService qs =
        new UpstashRedisQueueService(new ScalarRedisScriptExecutor(), 30_000L, "test");

    qs.pull(QUEUE_URL);
  }

  @Test(expected = IllegalStateException.class)
  public void pullRejectsInvalidPriorityFromRedis() {
    UpstashRedisQueueService qs =
        new UpstashRedisQueueService(new InvalidPriorityRedisScriptExecutor(), 30_000L, "test");

    qs.pull(QUEUE_URL);
  }

  @Test(expected = IllegalStateException.class)
  public void pullRejectsInvalidAttemptCountFromRedis() {
    UpstashRedisQueueService qs =
        new UpstashRedisQueueService(new InvalidAttemptsRedisScriptExecutor(), 30_000L, "test");

    qs.pull(QUEUE_URL);
  }

  private static final class CapturingRedisScriptExecutor implements RedisScriptExecutor {
    List<String> keys;

    @Override
    public Object eval(String script, List<String> keys, List<String> args) {
      this.keys = new ArrayList<>(keys);
      return "ok";
    }
  }

  private static final class ScalarRedisScriptExecutor implements RedisScriptExecutor {
    @Override
    public Object eval(String script, List<String> keys, List<String> args) {
      return "not-a-list";
    }
  }

  private static final class InvalidPriorityRedisScriptExecutor implements RedisScriptExecutor {
    @Override
    public Object eval(String script, List<String> keys, List<String> args) {
      return List.of("body", "receipt", "bad-priority", "1");
    }
  }

  private static final class InvalidAttemptsRedisScriptExecutor implements RedisScriptExecutor {
    @Override
    public Object eval(String script, List<String> keys, List<String> args) {
      return List.of("body", "receipt", "1", "bad-attempts");
    }
  }

  private static final class TestClock {
    private long now = 1_000L;

    void advance(long millis) {
      now += millis;
    }
  }

  private static final class FakeRedisScriptExecutor implements RedisScriptExecutor {
    private final Map<String, State> states = new ConcurrentHashMap<>();
    private final TestClock clock;

    FakeRedisScriptExecutor(TestClock clock) {
      this.clock = clock;
    }

    @Override
    public synchronized Object eval(String script, List<String> keys, List<String> args) {
      if (keys.size() == 5) return push(keys, args);
      if (args.size() == 2) return pull(keys, args);
      if (args.size() == 1) return delete(keys, args);
      throw new IllegalArgumentException("Unsupported fake Redis command");
    }

    private Object push(List<String> keys, List<String> args) {
      State state = state(keys.get(1));
      long seq = ++state.sequence;
      String member = String.format("%019d:%s", seq, args.get(0));
      Entry entry = new Entry(member, args.get(1), Integer.parseInt(args.get(2)));
      state.entries.put(member, entry);
      state.visible.add(entry);
      return member;
    }

    private Object pull(List<String> keys, List<String> args) {
      State state = state(keys.get(1));
      long now = clock.now;
      long timeout = Long.parseLong(args.get(0));
      String receipt = args.get(1);
      promoteExpired(state, now);

      Entry entry = state.visible.pollFirst();
      if (entry == null) return null;

      entry.attempts++;
      entry.receiptId = receipt;
      entry.visibleAt = now + timeout;
      state.inflight.add(entry);
      state.receiptToEntry.put(receipt, entry);
      return List.of(entry.body, receipt, String.valueOf(entry.priority), entry.attempts);
    }

    private Object delete(List<String> keys, List<String> args) {
      State state = state(keys.get(1));
      promoteExpired(state, clock.now);
      Entry entry = state.receiptToEntry.remove(args.get(0));
      if (entry == null) return 0L;
      state.inflight.remove(entry);
      state.entries.remove(entry.member);
      entry.receiptId = null;
      return 1L;
    }

    private void promoteExpired(State state, long now) {
      while (!state.inflight.isEmpty()) {
        Entry entry = state.inflight.first();
        if (entry.visibleAt > now) return;
        state.inflight.pollFirst();
        if (entry.receiptId != null) state.receiptToEntry.remove(entry.receiptId);
        entry.receiptId = null;
        state.visible.add(entry);
      }
    }

    private State state(String visibleKey) {
      return states.computeIfAbsent(visibleKey, ignored -> new State());
    }
  }

  private static final class State {
    long sequence;
    final NavigableSet<Entry> visible =
        new TreeSet<>(Comparator.comparingInt((Entry e) -> -e.priority).thenComparing(e -> e.member));
    final NavigableSet<Entry> inflight =
        new TreeSet<>(Comparator.comparingLong((Entry e) -> e.visibleAt).thenComparing(e -> e.member));
    final Map<String, Entry> entries = new HashMap<>();
    final Map<String, Entry> receiptToEntry = new HashMap<>();
  }

  private static final class Entry {
    final String member;
    final String body;
    final int priority;
    int attempts;
    long visibleAt;
    String receiptId;

    Entry(String member, String body, int priority) {
      this.member = member;
      this.body = body;
      this.priority = priority;
    }
  }
}
