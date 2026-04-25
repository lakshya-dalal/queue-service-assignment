package com.example;

import java.util.UUID;

/**
 * Small CLI-style demo for verifying Upstash Redis integration end-to-end.
 *
 * <p>Reads credentials from environment variables (see README) and exercises:
 * push -> pull -> pull -> delete -> pull.
 *
 * <p>Expected after running:
 * - You will see several keys in the Upstash Data Browser under the configured namespace.
 * - When no queue URL is passed, the demo uses a fresh queue URL so repeated runs stay deterministic.
 * - This demo only deletes the first pulled message, so the second and third pulled messages remain
 *   "in-flight" (invisible) until you delete them by receipt id or they expire and become visible
 *   again.
 *
 * <p>This is intentionally not a test. It is a manual smoke tool for local verification.
 */
public final class UpstashRedisDemo {

  public static void main(String[] args) throws Exception {
    // Fail early with a friendly message if required credentials are missing.
    requireEnv("UPSTASH_REDIS_REST_URL");
    requireEnv("UPSTASH_REDIS_REST_TOKEN");

    String queueUrl =
        args.length > 0 && args[0] != null && !args[0].isBlank()
            ? args[0]
            : "https://queue.example.com/account/orders/" + UUID.randomUUID();

    UpstashRedisQueueService qs = new UpstashRedisQueueService();

    System.out.println("Queue URL: " + queueUrl);
    System.out.println("Namespace: " + envOrDefault("UPSTASH_REDIS_NAMESPACE", "queue-service"));
    System.out.println("Visibility timeout seconds: " + (qs.visibilityTimeoutMillis() / 1000L));

    qs.push(queueUrl, "low-priority", 1);
    qs.push(queueUrl, "high-priority", 10);
    qs.push(queueUrl, "default-priority"); // priority 0

    Message first = qs.pull(queueUrl);
    System.out.println("Pulled #1: body=" + first.getBody() + ", priority=" + first.getPriority()
        + ", attempts=" + first.getAttempts());

    Message second = qs.pull(queueUrl);
    System.out.println("Pulled #2: body=" + second.getBody() + ", priority=" + second.getPriority()
        + ", attempts=" + second.getAttempts());

    qs.delete(queueUrl, first.getReceiptId());
    System.out.println("Deleted #1");

    Message third = qs.pull(queueUrl);
    System.out.println(
        "Pulled #3: "
            + (third == null
                ? "null"
                : "body="
                    + third.getBody()
                    + ", priority="
                    + third.getPriority()
                    + ", attempts="
                    + third.getAttempts()));

    System.out.println("Done. Check Upstash Data Browser for keys with prefix: "
        + envOrDefault("UPSTASH_REDIS_NAMESPACE", "queue-service") + ":queue:");
  }

  private static void requireEnv(String name) {
    String value = System.getenv(name);
    if (value == null || value.isBlank()) {
      System.err.println("Missing required env var: " + name);
      System.err.println("Load .env into your shell or export the variable, then re-run.");
      System.exit(2);
    }
  }

  private static String envOrDefault(String name, String defaultValue) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? defaultValue : value;
  }

  private UpstashRedisDemo() {}
}
