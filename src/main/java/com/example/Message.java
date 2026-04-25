package com.example;

/**
 * Immutable-priority message returned to consumers by {@link QueueService#pull}.
 *
 * Internal tracking state (visibility timeout, insertion sequence) lives in
 * {@code InMemoryQueueService.QueueEntry}, not here. This class is the public
 * consumer-facing object: body, receipt handle, priority, and attempt count.
 */
public class Message {

  /** How many times this message has been delivered. */
  private int attempts;

  /** Unique handle assigned on each delivery; used by delete() to acknowledge processing. */
  private String receiptId;

  /** Higher value = higher priority. Must be >= 0. Immutable after construction. */
  private final int priority;

  private String msgBody;

  // ---------------------------------------------------------------------------
  // Constructors - all delegate to the canonical constructor.
  // ---------------------------------------------------------------------------

  Message(String msgBody) {
    this(msgBody, null, 0, 0);
  }

  Message(String msgBody, int priority) {
    this(msgBody, null, priority, 0);
  }

  /** Used by FileQueueService and SqsQueueService: body + receipt, default priority. */
  Message(String msgBody, String receiptId) {
    this(msgBody, receiptId, 0, 0);
  }

  Message(String msgBody, String receiptId, int priority) {
    this(msgBody, receiptId, priority, 0);
  }

  /** Canonical constructor. */
  Message(String msgBody, String receiptId, int priority, int attempts) {
    validatePriority(priority);
    if (attempts < 0) throw new IllegalArgumentException("attempts must be >= 0, was: " + attempts);
    this.msgBody = msgBody;
    this.receiptId = receiptId;
    this.priority = priority;
    this.attempts = attempts;
  }

  // ---------------------------------------------------------------------------
  // Validation - static so callers can validate before allocating a Message.
  // ---------------------------------------------------------------------------

  static void validatePriority(int priority) {
    if (priority < 0)
      throw new IllegalArgumentException("priority must be >= 0, was: " + priority);
  }

  // ---------------------------------------------------------------------------
  // Getters
  // ---------------------------------------------------------------------------

  public String getReceiptId() { return receiptId; }

  public String getBody() { return msgBody; }

  public int getPriority() { return priority; }

  public int getAttempts() { return attempts; }
}
