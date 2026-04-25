package com.example;

import com.example.upstash.RedisScriptExecutor;
import com.example.upstash.UpstashRedisConstants;
import com.example.upstash.UpstashRedisHttpRedisScriptExecutor;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;

/**
 * Distributed Redis-backed implementation of {@link QueueService} for Upstash.
 *
 * <p>This class is intentionally organized around queue behavior rather than transport details:
 * configuration loading, key layout, and the public {@code push}/{@code pull}/{@code delete}
 * contract live here, while the Lua scripts and REST plumbing live in the
 * {@code com.example.upstash} helper package.
 *
 * <p>The important design point for Task 2 is that correctness comes from Redis, not Java locks.
 * Each state transition is executed as a single Lua script, so multiple pods or JVMs can safely
 * operate on the same queue with at-least-once delivery, visibility timeout redelivery, receipt
 * based delete, and priority-aware ordering. Visibility expiry is evaluated using Redis server
 * time inside the script, so correctness does not depend on clocks being perfectly synchronized
 * across application hosts.
 *
 * <p>Key layout (per queueUrl):
 * - Visible messages: a sorted set ordered by priority (higher first) and FIFO within priority.
 * - In-flight messages: a sorted set scored by (now + visibility timeout).
 * - Receipts: two hashes to support delete-by-receipt and to invalidate stale receipts on redelivery.
 * - Bodies / priority / attempts: stored in hashes keyed by an internal member id.
 *
 * <p>Configuration:
 * - `upstashRedisRestUrl`, `upstashRedisRestToken` must be provided (env overrides are supported).
 * - `upstashRedisVisibilityTimeoutSeconds` comes from `config.properties` as a single source of truth.
 */
public class UpstashRedisQueueService implements QueueService {

  private final RedisScriptExecutor redis;
  private final long visibilityTimeoutMillis;
  private final String namespace;

  public UpstashRedisQueueService() {
    this(loadConfig());
  }

  UpstashRedisQueueService(
      RedisScriptExecutor redis,
      long visibilityTimeoutMillis,
      String namespace) {
    this.redis = Objects.requireNonNull(redis, "redis");
    this.visibilityTimeoutMillis =
        visibilityTimeoutMillis > 0
            ? visibilityTimeoutMillis
            : UpstashRedisConstants.DEFAULT_VISIBILITY_TIMEOUT_MILLIS;
    this.namespace =
        isBlank(namespace) ? UpstashRedisConstants.DEFAULT_NAMESPACE : namespace.trim();
  }

  private UpstashRedisQueueService(Properties config) {
    this(
        new UpstashRedisHttpRedisScriptExecutor(
            requiredConfig(
                config,
                UpstashRedisConstants.PROP_REST_URL,
                UpstashRedisConstants.ENV_REST_URL),
            requiredConfig(
                config,
                UpstashRedisConstants.PROP_REST_TOKEN,
                UpstashRedisConstants.ENV_REST_TOKEN),
            Duration.ofMillis(
                parseLong(
                    config,
                    UpstashRedisConstants.PROP_HTTP_TIMEOUT_MILLIS,
                    5_000L))),
        parseVisibilityTimeoutMillis(config),
        config.getProperty(
            UpstashRedisConstants.PROP_NAMESPACE, UpstashRedisConstants.DEFAULT_NAMESPACE));
  }

  @Override
  public void push(String queueUrl, String messageBody) {
    push(queueUrl, messageBody, UpstashRedisConstants.DEFAULT_PRIORITY);
  }

  /** Priority overload: higher number = served first; default priority is 0. */
  public void push(String queueUrl, String messageBody, int priority) {
    requireValidQueueUrl(queueUrl);
    if (messageBody == null) throw new IllegalArgumentException("messageBody must not be null");
    Message.validatePriority(priority);

    List<String> keys = keysFor(queueUrl);
    redis.eval(
        UpstashRedisConstants.PUSH_SCRIPT,
        list(keys.get(0), keys.get(1), keys.get(7), keys.get(3), keys.get(4)),
        list(UUID.randomUUID().toString(), messageBody, String.valueOf(priority)));
  }

  /**
   * Receives a single message (or {@code null} if empty).
   *
   * <p>Semantics:
   * - Pull does not permanently remove the message; it becomes invisible for the visibility timeout.
   * - If not deleted within the timeout, it becomes visible again (at-least-once delivery).
   * - Each delivery attempt returns a new receipt id (stale receipts cannot delete redelivered items).
   */
  @Override
  public Message pull(String queueUrl) {
    if (isBlank(queueUrl)) return null;

    List<Object> result =
        asList(
            redis.eval(
                UpstashRedisConstants.PULL_SCRIPT,
                keysFor(queueUrl),
                list(String.valueOf(visibilityTimeoutMillis), UUID.randomUUID().toString())));

    if (result == null || result.isEmpty()) return null;
    return new Message(
        asString(result.get(0)),
        asString(result.get(1)),
        parseInt(asString(result.get(2)), "priority"),
        parseInt(asString(result.get(3)), "attempts"));
  }

  /**
   * Deletes a previously received message by receipt id.
   *
   * <p>This is intentionally idempotent:
   * - Wrong/stale receipt ids are treated as no-ops.
   * - If the message has already expired and been re-queued, the old receipt cannot delete it.
   */
  @Override
  public void delete(String queueUrl, String receiptId) {
    if (isBlank(queueUrl) || isBlank(receiptId)) return;
    redis.eval(
        UpstashRedisConstants.DELETE_SCRIPT,
        keysFor(queueUrl),
        list(receiptId));
  }

  long visibilityTimeoutMillis() {
    return visibilityTimeoutMillis;
  }

  private List<String> keysFor(String queueUrl) {
    String queueId = sha256Hex(queueUrl);
    String base = namespace + ":queue:" + queueId + ":";
    return list(
        base + "seq",
        base + "visible",
        base + "inflight",
        base + "priority",
        base + "attempts",
        base + "receipt-member",
        base + "member-receipt",
        base + "body");
  }

  private static Properties loadConfig() {
    Properties props = new Properties();
    try (InputStream in =
        UpstashRedisQueueService.class.getClassLoader().getResourceAsStream("config.properties")) {
      if (in != null) props.load(in);
    } catch (IOException e) {
      throw new IllegalStateException("Unable to load config.properties", e);
    }

    mergeEnv(props, UpstashRedisConstants.PROP_REST_URL, UpstashRedisConstants.ENV_REST_URL);
    mergeEnv(props, UpstashRedisConstants.PROP_REST_TOKEN, UpstashRedisConstants.ENV_REST_TOKEN);
    mergeEnv(props, UpstashRedisConstants.PROP_NAMESPACE, UpstashRedisConstants.ENV_NAMESPACE);
    mergeEnv(
        props,
        UpstashRedisConstants.PROP_HTTP_TIMEOUT_MILLIS,
        UpstashRedisConstants.ENV_HTTP_TIMEOUT_MILLIS);
    return props;
  }

  private static void mergeEnv(Properties props, String propertyName, String envName) {
    String value = System.getenv(envName);
    if (!isBlank(value)) props.setProperty(propertyName, value);
  }

  private static String requiredConfig(Properties config, String propertyName, String envName) {
    String value = config.getProperty(propertyName);
    if (isBlank(value)) {
      throw new IllegalStateException(
          "Missing " + propertyName + ". Set it in config.properties or export " + envName + ".");
    }
    return value.trim();
  }

  private static long parseVisibilityTimeoutMillis(Properties props) {
    // Keep Redis visibility timeout configurable via config.properties (single source of truth).
    // Fall back to the shared `visibilityTimeout` property for compatibility with the base project.
    long seconds =
        parseLong(
            props,
            UpstashRedisConstants.PROP_VISIBILITY_TIMEOUT_SECONDS,
            parseLong(props, UpstashRedisConstants.PROP_VISIBILITY_TIMEOUT, 30L));
    try {
      return seconds > 0
          ? Math.multiplyExact(seconds, 1000L)
          : UpstashRedisConstants.DEFAULT_VISIBILITY_TIMEOUT_MILLIS;
    } catch (ArithmeticException e) {
      return UpstashRedisConstants.DEFAULT_VISIBILITY_TIMEOUT_MILLIS;
    }
  }

  private static long parseLong(Properties props, String name, long defaultValue) {
    try {
      return Long.parseLong(props.getProperty(name, String.valueOf(defaultValue)).trim());
    } catch (NumberFormatException e) {
      return defaultValue;
    }
  }

  private static int parseInt(String value, String fieldName) {
    try {
      return Integer.parseInt(value);
    } catch (NumberFormatException e) {
      throw new IllegalStateException("Invalid Redis " + fieldName + " value: " + value, e);
    }
  }

  private static void requireValidQueueUrl(String queueUrl) {
    if (isBlank(queueUrl)) throw new IllegalArgumentException("queueUrl must not be null or blank");
  }

  static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }

  private static String asString(Object value) {
    return value == null ? null : String.valueOf(value);
  }

  @SuppressWarnings("unchecked")
  private static List<Object> asList(Object value) {
    if (value == null) return null;
    if (!(value instanceof List)) {
      throw new IllegalStateException("Expected Redis array result, got: " + value);
    }
    return (List<Object>) value;
  }

  private static List<String> list(String... values) {
    List<String> list = new ArrayList<>(values.length);
    Collections.addAll(list, values);
    return list;
  }

  private static String sha256Hex(String value) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      byte[] bytes = digest.digest(value.getBytes(StandardCharsets.UTF_8));
      StringBuilder out = new StringBuilder(bytes.length * 2);
      for (byte b : bytes) out.append(String.format(Locale.ROOT, "%02x", b));
      return out.toString();
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }
}
