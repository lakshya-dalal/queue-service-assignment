package com.example.upstash;

import java.util.concurrent.TimeUnit;

/**
 * Shared defaults, property names, and Lua scripts for the Upstash Redis queue backend.
 *
 * <p>All queue correctness (visibility timeout, receipt handling, priority ordering) is enforced by
 * these Lua scripts running atomically in Redis.
 */
public final class UpstashRedisConstants {

  public static final int DEFAULT_PRIORITY = 0;
  public static final long DEFAULT_VISIBILITY_TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(30);
  public static final String DEFAULT_NAMESPACE = "queue-service";

  public static final String PROP_REST_URL = "upstashRedisRestUrl";
  public static final String PROP_REST_TOKEN = "upstashRedisRestToken";
  public static final String PROP_NAMESPACE = "upstashRedisNamespace";
  public static final String PROP_HTTP_TIMEOUT_MILLIS = "upstashRedisHttpTimeoutMillis";
  public static final String PROP_VISIBILITY_TIMEOUT_SECONDS = "upstashRedisVisibilityTimeoutSeconds";
  public static final String PROP_VISIBILITY_TIMEOUT = "visibilityTimeout";

  public static final String ENV_REST_URL = "UPSTASH_REDIS_REST_URL";
  public static final String ENV_REST_TOKEN = "UPSTASH_REDIS_REST_TOKEN";
  public static final String ENV_NAMESPACE = "UPSTASH_REDIS_NAMESPACE";
  public static final String ENV_HTTP_TIMEOUT_MILLIS = "UPSTASH_REDIS_HTTP_TIMEOUT_MILLIS";

  public static final String PUSH_SCRIPT =
      "local seq = redis.call('INCR', KEYS[1])\n"
          + "local member = string.format('%019d:%s', seq, ARGV[1])\n"
          + "redis.call('HSET', KEYS[3], member, ARGV[2])\n"
          + "redis.call('HSET', KEYS[4], member, ARGV[3])\n"
          + "redis.call('HSET', KEYS[5], member, 0)\n"
          + "redis.call('ZADD', KEYS[2], -tonumber(ARGV[3]), member)\n"
          + "return member";

  public static final String PULL_SCRIPT =
      "local now = redis.call('TIME')\n"
          + "local nowMillis = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)\n"
          + "local expired = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', nowMillis)\n"
          + "for i, member in ipairs(expired) do\n"
          + "  redis.call('ZREM', KEYS[3], member)\n"
          + "  local oldReceipt = redis.call('HGET', KEYS[7], member)\n"
          + "  if oldReceipt then redis.call('HDEL', KEYS[6], oldReceipt) end\n"
          + "  redis.call('HDEL', KEYS[7], member)\n"
          + "  local priority = redis.call('HGET', KEYS[4], member)\n"
          + "  if priority then redis.call('ZADD', KEYS[2], -tonumber(priority), member) end\n"
          + "end\n"
          + "local item = redis.call('ZRANGE', KEYS[2], 0, 0)\n"
          + "local member = item[1]\n"
          + "if not member then return nil end\n"
          + "redis.call('ZREM', KEYS[2], member)\n"
          + "local attempts = redis.call('HINCRBY', KEYS[5], member, 1)\n"
          + "local visibleAt = nowMillis + tonumber(ARGV[1])\n"
          + "redis.call('ZADD', KEYS[3], visibleAt, member)\n"
          + "redis.call('HSET', KEYS[6], ARGV[2], member)\n"
          + "redis.call('HSET', KEYS[7], member, ARGV[2])\n"
          + "local body = redis.call('HGET', KEYS[8], member)\n"
          + "local priority = redis.call('HGET', KEYS[4], member)\n"
          + "return {body, ARGV[2], priority, attempts}";

  public static final String DELETE_SCRIPT =
      "local now = redis.call('TIME')\n"
          + "local nowMillis = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)\n"
          + "local expired = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', nowMillis)\n"
          + "for i, expiredMember in ipairs(expired) do\n"
          + "  redis.call('ZREM', KEYS[3], expiredMember)\n"
          + "  local oldReceipt = redis.call('HGET', KEYS[7], expiredMember)\n"
          + "  if oldReceipt then redis.call('HDEL', KEYS[6], oldReceipt) end\n"
          + "  redis.call('HDEL', KEYS[7], expiredMember)\n"
          + "  local priority = redis.call('HGET', KEYS[4], expiredMember)\n"
          + "  if priority then redis.call('ZADD', KEYS[2], -tonumber(priority), expiredMember) end\n"
          + "end\n"
          + "local member = redis.call('HGET', KEYS[6], ARGV[1])\n"
          + "if not member then return 0 end\n"
          + "redis.call('ZREM', KEYS[3], member)\n"
          + "redis.call('HDEL', KEYS[6], ARGV[1])\n"
          + "redis.call('HDEL', KEYS[7], member)\n"
          + "redis.call('HDEL', KEYS[5], member)\n"
          + "redis.call('HDEL', KEYS[4], member)\n"
          + "redis.call('HDEL', KEYS[8], member)\n"
          + "return 1";

  private UpstashRedisConstants() {}
}
