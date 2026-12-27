/*
 * Copyright (c) 2026 Sonu Kumar
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * You may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and limitations under the License.
 *
 */

package com.github.sonus21.rqueue.core.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.github.sonus21.rqueue.CoreUnitTest;
import com.github.sonus21.rqueue.core.DefaultRqueueMessageConverter;
import com.github.sonus21.rqueue.core.EndpointRegistry;
import com.github.sonus21.rqueue.core.ReactiveRqueueMessageEnqueuer;
import com.github.sonus21.rqueue.core.RqueueMessage;
import com.github.sonus21.rqueue.core.RqueueMessageEnqueuer;
import com.github.sonus21.rqueue.core.RqueueMessageTemplate;
import com.github.sonus21.rqueue.core.spi.Capabilities;
import com.github.sonus21.rqueue.core.spi.MessageBroker;
import com.github.sonus21.rqueue.core.support.RqueueMessageUtils;
import com.github.sonus21.rqueue.listener.QueueDetail;
import com.github.sonus21.rqueue.listener.RqueueMessageHeaders;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

@CoreUnitTest
class PartitionedEnqueuerTest {
  private static final String QUEUE = "payments";
  private static final String KEY = "tenant-a";
  private static final String PAYLOAD = "debit";
  private static final long DELAY = 5000L;
  private final QueueDetail queue =
      QueueDetail.builder().name(QUEUE).partitionCount(4).build();
  private final DefaultRqueueMessageConverter converter = new DefaultRqueueMessageConverter();
  private final MessageBroker broker = mock(MessageBroker.class);
  private RqueueMessageEnqueuer sync;
  private ReactiveRqueueMessageEnqueuer reactive;

  @BeforeEach
  void setUp() {
    EndpointRegistry.delete();
    EndpointRegistry.register(queue);
    var template = mock(RqueueMessageTemplate.class);
    var headers = RqueueMessageHeaders.emptyMessageHeaders();
    sync = new RqueueMessageEnqueuerImpl(template, broker, converter, headers, () -> "generated");
    reactive = new ReactiveRqueueMessageEnqueuerImpl(
        template, broker, converter, headers, () -> "generated");
    when(broker.capabilities())
        .thenReturn(new Capabilities(true, false, false, false, false, false));
    when(broker.enqueueReactive(any(), any())).thenReturn(Mono.empty());
    when(broker.enqueueWithDelayReactive(any(), any(), anyLong())).thenReturn(Mono.empty());
  }

  @AfterEach
  void clearQueues() {
    EndpointRegistry.delete();
  }

  @Test
  void immediateMessagesKeepTheKeySeparateFromTheId() {
    assertEquals("generated", sync.enqueueWithKey(QUEUE, KEY, PAYLOAD));
    assertTrue(sync.enqueueWithKey(QUEUE, KEY, "provided", PAYLOAD));
    StepVerifier.create(reactive.enqueueWithKey(QUEUE, KEY, PAYLOAD))
        .expectNext("generated")
        .verifyComplete();
    StepVerifier.create(reactive.enqueueWithKey(QUEUE, KEY, "provided", PAYLOAD))
        .expectNext(true)
        .verifyComplete();
    assertImmediateMessages(null);
  }

  @Test
  void retryOverridesKeepTheSamePartition() {
    assertEquals("generated", sync.enqueueWithKeyAndRetry(QUEUE, KEY, PAYLOAD, 3));
    assertTrue(sync.enqueueWithKeyAndRetry(QUEUE, KEY, "provided", PAYLOAD, 3));
    StepVerifier.create(reactive.enqueueWithKeyAndRetry(QUEUE, KEY, PAYLOAD, 3))
        .expectNext("generated")
        .verifyComplete();
    StepVerifier.create(reactive.enqueueWithKeyAndRetry(QUEUE, KEY, "provided", PAYLOAD, 3))
        .expectNext(true)
        .verifyComplete();
    assertImmediateMessages(3);
  }

  @Test
  void delayedMessagesAreScheduledOnce() {
    assertEquals("generated", sync.enqueueInWithKey(QUEUE, KEY, PAYLOAD, DELAY));
    assertTrue(sync.enqueueInWithKey(QUEUE, KEY, "provided", PAYLOAD, DELAY));
    StepVerifier.create(reactive.enqueueInWithKey(QUEUE, KEY, PAYLOAD, DELAY))
        .expectNext("generated")
        .verifyComplete();
    StepVerifier.create(reactive.enqueueInWithKey(QUEUE, KEY, "provided", PAYLOAD, DELAY))
        .expectNext(true)
        .verifyComplete();
    assertScheduledMessages(0);
  }

  @Test
  void periodicMessagesPreserveThePeriodAndHash() {
    assertEquals("generated", sync.enqueuePeriodicWithKey(QUEUE, KEY, PAYLOAD, DELAY));
    assertTrue(sync.enqueuePeriodicWithKey(QUEUE, KEY, "provided", PAYLOAD, DELAY));
    StepVerifier.create(reactive.enqueuePeriodicWithKey(QUEUE, KEY, PAYLOAD, DELAY))
        .expectNext("generated")
        .verifyComplete();
    StepVerifier.create(reactive.enqueuePeriodicWithKey(QUEUE, KEY, "provided", PAYLOAD, DELAY))
        .expectNext(true)
        .verifyComplete();
    assertScheduledMessages(DELAY);
  }

  @Test
  void invalidKeyOrPayloadFailsBeforePublishing() {
    assertThrows(IllegalArgumentException.class, () -> sync.enqueueWithKey(QUEUE, KEY, null));
    assertThrows(
        IllegalArgumentException.class, () -> reactive.enqueueWithKey(QUEUE, null, PAYLOAD));
    assertThrows(IllegalArgumentException.class, () -> sync.enqueueWithKey(QUEUE, " ", PAYLOAD));
    assertThrows(IllegalArgumentException.class, () -> reactive.enqueue(QUEUE, PAYLOAD));
    verifyNoInteractions(broker);
  }

  private void assertImmediateMessages(Integer retries) {
    var messages = ArgumentCaptor.forClass(RqueueMessage.class);
    verify(broker, times(2)).enqueue(eq(queue), isNull(), messages.capture());
    verify(broker, times(2)).enqueueReactive(eq(queue), messages.capture());
    assertEnvelopes(messages.getAllValues(), retries, 0);
  }

  private void assertScheduledMessages(long period) {
    var messages = ArgumentCaptor.forClass(RqueueMessage.class);
    verify(broker, times(2)).enqueueWithDelay(eq(queue), messages.capture(), eq(DELAY));
    verify(broker, times(2)).enqueueWithDelayReactive(eq(queue), messages.capture(), eq(DELAY));
    assertEnvelopes(messages.getAllValues(), null, period);
  }

  private void assertEnvelopes(List<RqueueMessage> messages, Integer retries, long period) {
    assertEquals(
        List.of("generated", "provided", "generated", "provided"),
        messages.stream().map(RqueueMessage::getId).toList());
    for (RqueueMessage message : messages) {
      assertEquals(PAYLOAD, RqueueMessageUtils.convertMessageToObject(message, converter));
      assertEquals(QUEUE, message.getQueueName());
      assertEquals(
          -502566269, message.getMessageHeaders().get(RqueueMessageHeaders.PARTITION_HASH));
      assertEquals(retries, message.getRetryCount());
      assertEquals(period, message.getPeriod());
    }
  }
}
