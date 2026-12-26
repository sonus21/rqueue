/*
 * Copyright (c) 2026 Sonu Kumar
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.sonus21.rqueue.core;

/**
 * Producer API for queues declared with {@code @RqueueListener(partitionCount = "4")}.
 * Inject this interface to expose only keyed operations. The partition key determines ordering
 * independently of the message ID. Listeners receive the original payload.
 */
public interface PartitionedRqueueMessageEnqueuer {

  /** Publish a message using a stable, nonblank partition key. Returns the generated message ID. */
  String enqueueWithKey(String queueName, String partitionKey, Object message);

  /** Publish a message using a stable, nonblank partition key. Uses the supplied message ID. */
  boolean enqueueWithKey(String queueName, String partitionKey, String messageId, Object message);

  /** Join the partition when the delay expires. Returns the generated message ID. */
  String enqueueInWithKey(
      String queueName, String partitionKey, Object message, long delayInMilliSecs);

  /** Join the partition when the delay expires. Uses the supplied message ID. */
  boolean enqueueInWithKey(
      String queueName,
      String partitionKey,
      String messageId,
      Object message,
      long delayInMilliSecs);

  /** Schedule recurring work with the same partition key. Returns the generated message ID. */
  String enqueuePeriodicWithKey(String queueName, String partitionKey, Object message, long period);

  /** Schedule recurring work with the same partition key. Uses the supplied message ID. */
  boolean enqueuePeriodicWithKey(
      String queueName, String partitionKey, String messageId, Object message, long period);

  /** Override the retry count for this message. Returns the generated message ID. */
  String enqueueWithKeyAndRetry(
      String queueName, String partitionKey, Object message, int retryCount);

  /** Override the retry count for this message. Uses the supplied message ID. */
  boolean enqueueWithKeyAndRetry(
      String queueName, String partitionKey, String messageId, Object message, int retryCount);
}
