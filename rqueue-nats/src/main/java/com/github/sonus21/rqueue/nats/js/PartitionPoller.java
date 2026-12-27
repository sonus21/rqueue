/*
 * Copyright (c) 2026 Sonu Kumar
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.sonus21.rqueue.nats.js;

import io.nats.client.JetStreamSubscription;
import io.nats.client.Message;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Round-robin pulls for one logical consumer. JetStream enforces exclusion across processes. */
final class PartitionPoller {
  private static final Logger log = Logger.getLogger(PartitionPoller.class.getName());
  private static final long PROBE_MS = 3;
  private static final long IDLE_SWEEP_MS = 200;
  private final List<JetStreamSubscription> subscriptions;
  private final long idleWaitMs;
  private int next;

  PartitionPoller(List<JetStreamSubscription> subscriptions) {
    this.subscriptions = subscriptions;
    this.idleWaitMs = Math.max(PROBE_MS, IDLE_SWEEP_MS / subscriptions.size());
  }

  // A single reader per subscription keeps pull replies paired with their requests. Never pull
  // more than the caller can dispatch: buffered deliveries would start their ack timer too soon.
  synchronized List<Message> fetch(int batch, Duration wait) {
    List<Message> result = new ArrayList<>();
    long deadline = System.nanoTime() + wait.toNanos();
    int visited = 0;
    while (result.size() < batch && !Thread.currentThread().isInterrupted()) {
      long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
      if (remaining <= 0 && visited > 0) {
        break;
      }
      JetStreamSubscription sub = subscriptions.get(next);
      next = (next + 1) % subscriptions.size();
      try {
        // Always expire server-side pulls. A no-wait request can remain outstanding when
        // MaxAckPending is reached and steal the next delivery after another worker acks.
        long slice = visited < subscriptions.size() || !result.isEmpty() ? PROBE_MS : idleWaitMs;
        List<Message> messages = sub.fetch(1, Math.max(1, Math.min(slice, remaining)));
        if (messages.isEmpty() && !result.isEmpty()) {
          // Hand off ready deliveries promptly instead of holding them through an idle sweep.
          break;
        }
        result.addAll(messages);
      } catch (RuntimeException e) {
        if (result.isEmpty()) {
          throw e;
        }
        log.log(Level.WARNING, "Returning partial batch after partition pull failed", e);
        break;
      }
      visited++;
      if (!result.isEmpty() && visited % subscriptions.size() == 0) {
        break;
      }
    }
    return result;
  }
}
