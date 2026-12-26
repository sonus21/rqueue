/*
 * Copyright (c) 2026 Sonu Kumar
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.sonus21.rqueue.spring.boot.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.sonus21.rqueue.annotation.RqueueListener;
import com.github.sonus21.rqueue.core.PartitionedRqueueMessageEnqueuer;
import com.github.sonus21.rqueue.core.ReactivePartitionedRqueueMessageEnqueuer;
import com.github.sonus21.rqueue.core.RqueueEndpointManager;
import com.github.sonus21.rqueue.core.RqueueMessageEnqueuer;
import io.nats.client.JetStreamManagement;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.data.redis.autoconfigure.DataRedisAutoConfiguration;
import org.springframework.boot.data.redis.autoconfigure.DataRedisReactiveAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.stereotype.Component;

@SpringBootTest(
    classes = NatsPartitionedListenerE2EIT.TestApp.class,
    properties = {
      "rqueue.backend=nats",
      "rqueue.reactive.enabled=true",
      "payments.partitions=4",
      "rqueue.nats.naming.stream-prefix=rqueue-js-partitionE2E-",
      "rqueue.nats.naming.subject-prefix=rqueue.js.partitionE2E."
    })
@Tag("nats")
class NatsPartitionedListenerE2EIT extends AbstractNatsBootIT {

  @BeforeAll
  static void wipeOwnedStreams() {
    deleteStreamsWithPrefix("rqueue-js-partitionE2E-");
  }

  @Autowired
  RqueueMessageEnqueuer regular;

  @Autowired
  PartitionedRqueueMessageEnqueuer producer;

  @Autowired
  RqueueEndpointManager endpoints;

  @Autowired
  JetStreamManagement jsm;

  @Autowired
  ReactivePartitionedRqueueMessageEnqueuer reactive;

  @Autowired
  Payments listener;

  @Test
  void producerOnlyQueueRoutesWithoutStartingConsumers() throws Exception {
    endpoints.registerQueue("external", 4);
    assertThat(regular.enqueueWithKey("external", "tenant-a", "id-external", "payload"))
        .isTrue();
    String stream = "rqueue-js-partitionE2E-external";
    var stored = jsm.getMessage(stream, 1);
    assertThat(stored.getSubject()).isEqualTo("rqueue.js.partitionE2E.external.partition.3");
    assertThat(stored.getHeaders().getFirst("X-RQ-Partition-Hash")).isEqualTo("-502566269");
    assertThat(stored.getHeaders().getFirst("X-RQ-KEY")).isNull();
    assertThat(new String(stored.getData(), StandardCharsets.UTF_8))
        .doesNotContain("tenant-a", "partitionKey", "partitionHash", "-502566269");
    assertThat(jsm.getConsumerNames(stream)).isEmpty();
    assertThatThrownBy(() -> endpoints.registerQueue("external", 2))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> endpoints.registerQueue("invalid", 0))
        .isInstanceOf(IllegalArgumentException.class);
    endpoints.registerQueue("ordinary");
    assertThatThrownBy(() -> producer.enqueueWithKey("ordinary", "A", "payload"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void blockedAccountDoesNotBlockOtherPartitions() throws Exception {
    assertThat(jsm.getConsumerNames("rqueue-js-partitionE2E-payments")).hasSize(4);
    assertThatThrownBy(() -> producer.enqueueWithKey("payments", " ", "blank key"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> regular.enqueue("payments", "missing key"))
        .isInstanceOf(IllegalArgumentException.class);
    try {
      assertThat(producer.enqueueWithKey("payments", "A", "debit")).isNotNull();
      assertThat(listener.started.await(10, TimeUnit.SECONDS)).isTrue();
      assertThat(reactive.enqueueWithKey("payments", "A", "credit").block(Duration.ofSeconds(5)))
          .isNotNull();
      assertThat(producer.enqueueWithKey("payments", "B", "other")).isNotNull();
      assertThat(listener.other.await(10, TimeUnit.SECONDS)).isTrue();
      assertThat(listener.finished).containsExactly("other");
    } finally {
      listener.release.countDown();
    }
    assertThat(listener.done.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(listener.finished).containsExactly("other", "debit", "credit");
  }

  @SpringBootConfiguration
  @EnableAutoConfiguration(
      exclude = {DataRedisAutoConfiguration.class, DataRedisReactiveAutoConfiguration.class})
  @Import(Payments.class)
  static class TestApp {}

  @Component
  static class Payments {
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final CountDownLatch other = new CountDownLatch(1);
    final CountDownLatch done = new CountDownLatch(3);
    final List<String> finished = new CopyOnWriteArrayList<>();

    @RqueueListener(
        value = "payments",
        partitionCount = "${payments.partitions}",
        concurrency = "3",
        batchSize = "3")
    void process(String payment) throws InterruptedException {
      if ("debit".equals(payment)) {
        started.countDown();
        release.await(20, TimeUnit.SECONDS);
      }
      finished.add(payment);
      if ("other".equals(payment)) {
        other.countDown();
      }
      done.countDown();
    }
  }
}
