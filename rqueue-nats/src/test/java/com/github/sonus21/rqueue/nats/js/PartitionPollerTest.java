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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.github.sonus21.rqueue.nats.NatsUnitTest;
import io.nats.client.JetStreamSubscription;
import io.nats.client.Message;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

@NatsUnitTest
class PartitionPollerTest {
  private static final Duration WAIT = Duration.ofSeconds(5);
  private final JetStreamSubscription first = mock(JetStreamSubscription.class);
  private final JetStreamSubscription second = mock(JetStreamSubscription.class);
  private final JetStreamSubscription third = mock(JetStreamSubscription.class);
  private final PartitionPoller poller = new PartitionPoller(List.of(first, second, third));

  @Test
  void failureBeforeDeliveryPropagatesAndTheNextPollAdvances() {
    var failure = new IllegalStateException("subscription closed");
    var available = mock(Message.class);
    when(first.fetch(eq(1), anyLong())).thenThrow(failure);
    when(second.fetch(eq(1), anyLong())).thenReturn(List.of(available));

    assertSame(failure, assertThrows(IllegalStateException.class, () -> poller.fetch(2, WAIT)));
    assertEquals(List.of(available), poller.fetch(1, WAIT));
    verifyNoInteractions(third);
  }

  @Test
  void failureMidBatchReturnsAlreadyDeliveredMessagesAndResumesAtNextPartition() {
    var ready = mock(Message.class);
    var remaining = mock(Message.class);
    when(first.fetch(eq(1), anyLong())).thenReturn(List.of(ready));
    when(second.fetch(eq(1), anyLong())).thenThrow(new IllegalStateException("pull failed"));
    when(third.fetch(eq(1), anyLong())).thenReturn(List.of(remaining));

    assertEquals(List.of(ready), poller.fetch(3, WAIT));
    verifyNoInteractions(third);
    assertEquals(List.of(remaining), poller.fetch(1, WAIT));
  }

  @Test
  void expiredDeadlineStillProbesOnceAndDoesNotPrefetch() {
    var ready = mock(Message.class);
    when(first.fetch(1, 1L)).thenReturn(List.of(ready));
    assertEquals(List.of(ready), poller.fetch(3, Duration.ZERO));
    verifyNoInteractions(second, third);
  }
}
