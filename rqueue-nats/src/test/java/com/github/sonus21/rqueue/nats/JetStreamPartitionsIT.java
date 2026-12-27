/*
 * Copyright (c) 2026 Sonu Kumar
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.sonus21.rqueue.nats;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.sonus21.rqueue.config.RqueueWebConfig;
import com.github.sonus21.rqueue.core.EndpointRegistry;
import com.github.sonus21.rqueue.core.RqueueMessage;
import com.github.sonus21.rqueue.core.spi.SubscriberView;
import com.github.sonus21.rqueue.enums.QueueType;
import com.github.sonus21.rqueue.listener.QueueDetail;
import com.github.sonus21.rqueue.listener.RqueueMessageHeaders;
import com.github.sonus21.rqueue.models.enums.DataType;
import com.github.sonus21.rqueue.models.request.MessageMoveRequest;
import com.github.sonus21.rqueue.nats.internal.NatsPartitions;
import com.github.sonus21.rqueue.nats.js.JetStreamMessageBroker;
import com.github.sonus21.rqueue.nats.service.NatsRqueueUtilityService;
import com.github.sonus21.rqueue.utils.PartitionUtils;
import io.nats.client.api.ConsumerConfiguration;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.messaging.MessageHeaders;

@NatsIntegrationTest
class JetStreamPartitionsIT extends AbstractJetStreamIT {
  private final String name = "partitions-" + System.nanoTime();
  private final String stream = "rqueue-js-" + name;

  private QueueDetail queue(int count) {
    QueueDetail q = mockQueue(name);
    when(q.getPartitionCount()).thenReturn(count);
    return q;
  }

  private JetStreamMessageBroker broker() {
    RqueueNatsConfig config = RqueueNatsConfig.defaults();
    return JetStreamMessageBroker.builder()
        .connection(connection)
        .config(config)
        .build();
  }

  private RqueueMessage event(String id, String key) {
    return RqueueMessage.builder()
        .id(id)
        .queueName(name)
        .messageHeaders(
            key == null
                ? null
                : new MessageHeaders(
                    Map.of(RqueueMessageHeaders.PARTITION_HASH, PartitionUtils.partitionHash(key))))
        .message(id)
        .build();
  }

  private RqueueMessage next(JetStreamMessageBroker broker, QueueDetail q, String id) {
    var messages = broker.pop(q, q.resolvedConsumerName(), 1, Duration.ofSeconds(3));
    assertEquals(List.of(id), messages.stream().map(RqueueMessage::getId).toList());
    return messages.get(0);
  }

  @Test
  void onePartitionSerializesDifferentKeys() {
    QueueDetail q = queue(1);
    try (var broker = broker()) {
      broker.enqueue(q, event("first", "A"));
      broker.enqueue(q, event("second", "B"));
      var first = next(broker, q, "first");
      assertTrue(
          broker.pop(q, q.resolvedConsumerName(), 1, Duration.ofMillis(100)).isEmpty());
      assertTrue(broker.ack(q, first));
      assertTrue(broker.ack(q, next(broker, q, "second")));
    }
  }

  @Test
  void competingWorkersCannotPassAnUnackedOrRetryingHead() throws Exception {
    QueueDetail q = queue(2);
    when(q.getNumRetry()).thenReturn(3);
    try (var a = broker();
        var b = broker()) {
      // With two partitions, A and C share partition 0 while D maps to partition 1.
      a.enqueue(q, event("debit", "A"));
      a.enqueue(q, event("credit", "A"));
      a.enqueue(q, event("collision", "C"));
      var debit = next(a, q, "debit");
      assertEquals(
          "1592744578",
          connection
              .jetStreamManagement()
              .getMessage(stream, 1)
              .getHeaders()
              .getFirst(NatsPartitions.HASH_HEADER));
      assertTrue(a.extendVisibilityTimeout(q, debit, 1000));
      b.enqueueReactive(q, event("other", "D")).block();
      var other = next(b, q, "other");
      assertTrue(b.ack(q, other));
      assertTrue(b.pop(q, q.resolvedConsumerName(), 10, Duration.ofMillis(100)).isEmpty());
      assertTrue(a.nack(q, debit, 500));
      assertTrue(b.pop(q, q.resolvedConsumerName(), 10, Duration.ofMillis(100)).isEmpty());
      var retry = next(b, q, "debit");
      assertEquals(1, retry.getFailureCount());
      assertTrue(b.ack(q, retry));
      assertTrue(a.ack(q, next(a, q, "credit")));
      assertTrue(b.ack(q, next(b, q, "collision")));
      assertEquals(2, connection.jetStreamManagement().getConsumerNames(stream).size());
    }
  }

  @Test
  void streamGroupsReplayIndependentlyAndBatchesContainAtMostOnePerPartition() throws Exception {
    QueueDetail live = mockQueue(name, QueueType.STREAM, "live");
    QueueDetail replay = mockQueue(name, QueueType.STREAM, "replay");
    when(live.getPartitionCount()).thenReturn(2);
    when(replay.getPartitionCount()).thenReturn(2);
    try (var broker = broker()) {
      broker.enqueue(live, event("a1", "A"));
      broker.enqueue(live, event("a2", "A"));
      broker.enqueue(live, event("d1", "D"));
      // An omitted consumer name must resolve to this listener's configured group.
      var batch = broker.pop(live, null, 10, Duration.ofSeconds(1));
      assertEquals(
          List.of("a1", "d1"), batch.stream().map(RqueueMessage::getId).sorted().toList());
      assertEquals(List.of(new SubscriberView("live", 1, 2)), broker.subscribers(live));
      assertEquals(Map.of("live", 1L), broker.consumerPendingSizes(live));
      assertEquals(3, broker.size(live));
      assertEquals(
          List.of("a2", "d1"),
          broker.peek(live, "live", 1, 2).stream().map(RqueueMessage::getId).toList());
      batch.forEach(m -> assertTrue(broker.ack(live, m)));
      connection.flush(Duration.ofSeconds(1));
      assertEquals(
          List.of("a2"),
          broker.peek(live, "live", 0, 2).stream().map(RqueueMessage::getId).toList());
      assertTrue(broker.ack(live, next(broker, live, "a2")));
      connection.flush(Duration.ofSeconds(1));
      assertEquals(0, broker.size(live));
      List<String> replayed = new java.util.ArrayList<>();
      for (int i = 0; i < 3; i++) {
        var message = broker.pop(replay, "replay", 1, Duration.ofSeconds(2)).get(0);
        replayed.add(message.getId());
        assertTrue(broker.ack(replay, message));
      }
      assertEquals(List.of("a1", "a2", "d1"), replayed.stream().sorted().toList());
      assertTrue(replayed.indexOf("a1") < replayed.indexOf("a2"));
    }
  }

  @Test
  void dlqRedrivePreservesHashAndUsesTheDestinationCount() throws Exception {
    QueueDetail q = queue(2);
    String dlq = name + "-failed";
    QueueDetail target = mockQueue(name + "-redrive");
    when(target.getPartitionCount()).thenReturn(7);
    EndpointRegistry.register(target);
    try (var broker = broker()) {
      broker.enqueue(q, event("bad", "D"));
      broker.enqueue(q, event("next", "D"));
      var bad = next(broker, q, "bad");
      broker.moveToDlq(q, dlq, bad, bad.toBuilder().failureCount(1).build(), 0);
      assertTrue(broker.ack(q, next(broker, q, "next")));

      var jsm = connection.jetStreamManagement();
      var dead = jsm.getMessage(stream + "-failed", 1);
      assertEquals("-1339759895", dead.getHeaders().getFirst(NatsPartitions.HASH_HEADER));
      broker.onQueueRegistered(target);
      RqueueWebConfig web = mock(RqueueWebConfig.class);
      when(web.getMaxMessageMoveCount()).thenReturn(1);
      var utility = new NatsRqueueUtilityService(
          web, null, null, null, jsm, connection.jetStream(), null, RqueueNatsConfig.defaults());
      var request = new MessageMoveRequest(dlq, DataType.LIST, target.getName(), DataType.LIST);
      assertTrue(utility.moveMessage(request).isValue());
      var redriven = jsm.getMessage(stream + "-redrive", 1);
      assertEquals("rqueue.js." + target.getName() + ".partition.4", redriven.getSubject());
      assertEquals("-1339759895", redriven.getHeaders().getFirst(NatsPartitions.HASH_HEADER));
      assertTrue(broker.ack(target, next(broker, target, "bad")));
    } finally {
      EndpointRegistry.delete();
    }
  }

  @Test
  void periodicDeliveriesKeepTheHashAcrossSchedules() throws Exception {
    QueueDetail q = queue(4);
    try (var broker = broker()) {
      assumeTrue(broker.capabilities().supportsDelayedEnqueue());
      var periodic = event("periodic", "tenant-a").toBuilder()
          .period(1000L)
          .processAt(System.currentTimeMillis() + 1000L)
          .build();
      broker.enqueueWithDelay(q, periodic, 1000L);
      for (int i = 0; i < 3; i++) {
        var delivered = next(broker, q, "periodic");
        var stored = connection
            .jetStreamManagement()
            .getLastMessage(stream, "rqueue.js." + name + ".partition.3");
        assertEquals("-502566269", stored.getHeaders().getFirst(NatsPartitions.HASH_HEADER));
        if (i < 2) {
          var next = delivered.toBuilder()
              .processAt(System.currentTimeMillis() + 1000L)
              .build();
          broker.scheduleNext(q, "ignored", next, 60L);
        }
        assertTrue(broker.ack(q, delivered));
      }
    }
  }

  @Test
  void schedulesTargetTheHashedWorkSubject() {
    QueueDetail q = queue(2);
    try (var broker = broker()) {
      assumeTrue(broker.capabilities().supportsDelayedEnqueue());
      broker.onQueueRegistered(q);
      broker.enqueueWithDelayReactive(q, event("delayed", "A"), 1000).block();
      assertTrue(
          broker.pop(q, q.resolvedConsumerName(), 1, Duration.ofMillis(100)).isEmpty());
      var delayed = next(broker, q, "delayed");
      assertTrue(broker.ack(q, delayed));
    }
  }

  @Test
  void refusesMissingKeysAndIncompatibleRoutingBeforePublishing() {
    QueueDetail q = queue(2);
    try (var a = broker();
        var b = broker();
        var plain = broker()) {
      a.onQueueRegistered(q);
      assertThrows(RqueueNatsException.class, () -> a.enqueue(q, event("missing", null)));
      assertThrows(RqueueNatsException.class, () -> a.enqueue(q, "high", event("high", "A")));
      assertThrows(RqueueNatsException.class, () -> b.enqueue(queue(3), event("wrong", "A")));
      assertThrows(RqueueNatsException.class, () -> plain.onQueueRegistered(queue(0)));
      assertThrows(RqueueNatsException.class, () -> a.onQueueRegistered(queue(3)));
      assertEquals(0, a.size(q));
    }
  }

  @Test
  void refusesExistingConsumerThatAllowsParallelDelivery() throws Exception {
    QueueDetail q = queue(2);
    try (var broker = broker()) {
      broker.onQueueRegistered(q);
      connection
          .jetStreamManagement()
          .addOrUpdateConsumer(
              stream,
              ConsumerConfiguration.builder()
                  .durable(q.resolvedConsumerName() + "-partition-0")
                  .filterSubject("rqueue.js." + name + ".partition.0")
                  .maxAckPending(2)
                  .build());
      assertThrows(
          RqueueNatsException.class,
          () -> broker.pop(q, q.resolvedConsumerName(), 1, Duration.ZERO));
    }
  }
}
