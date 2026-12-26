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
package com.github.sonus21.rqueue.spring.boot.integration;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.sonus21.rqueue.annotation.RqueueListener;
import com.github.sonus21.rqueue.core.RqueueMessageEnqueuer;
import com.github.sonus21.rqueue.enums.QueueType;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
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

/** Independent consumers on a retained stream each see every event in partition order. */
@SpringBootTest(
    classes = NatsMultipleListenersOnSameQueueE2EIT.TestApp.class,
    properties = {
      "rqueue.backend=nats",
      "rqueue.nats.naming.stream-prefix=" + NatsMultipleListenersOnSameQueueE2EIT.STREAM_PREFIX,
      "rqueue.nats.naming.subject-prefix=" + NatsMultipleListenersOnSameQueueE2EIT.SUBJECT_PREFIX
    })
@Tag("nats")
class NatsMultipleListenersOnSameQueueE2EIT extends AbstractNatsBootIT {

  static final String STREAM_PREFIX = "rqueue-js-multiListenerE2E-";
  static final String SUBJECT_PREFIX = "rqueue.js.multiListenerE2E.";

  @BeforeAll
  static void wipeOwnedStreams() {
    deleteStreamsWithPrefix(STREAM_PREFIX);
  }

  @Autowired
  RqueueMessageEnqueuer enqueuer;

  @Autowired
  ListenerOne one;

  @Autowired
  ListenerTwo two;

  @Test
  void bothListenersReceiveAllMessages() throws Exception {
    for (int i = 0; i < 5; i++) {
      enqueuer.enqueueWithKey("multi", "tenant-a", "a-" + i);
      enqueuer.enqueueWithKey("multi", "tenant-b", "b-" + i);
    }
    assertThat(one.latch.await(20, TimeUnit.SECONDS)).isTrue();
    assertThat(two.latch.await(20, TimeUnit.SECONDS)).isTrue();
    for (List<String> messages : List.of(one.received, two.received)) {
      assertThat(messages)
          .hasSize(10)
          .containsSubsequence("a-0", "a-1", "a-2", "a-3", "a-4")
          .containsSubsequence("b-0", "b-1", "b-2", "b-3", "b-4");
    }
  }

  @SpringBootConfiguration
  @EnableAutoConfiguration(
      exclude = {DataRedisAutoConfiguration.class, DataRedisReactiveAutoConfiguration.class})
  @Import({ListenerOne.class, ListenerTwo.class})
  static class TestApp {}

  @Component
  static class ListenerOne {
    final CountDownLatch latch = new CountDownLatch(10);
    final List<String> received = Collections.synchronizedList(new ArrayList<>());

    @RqueueListener(
        value = "multi",
        mode = QueueType.STREAM,
        consumerName = "live",
        partitionCount = "4")
    void onMessage(String payload) {
      received.add(payload);
      latch.countDown();
    }
  }

  @Component
  static class ListenerTwo {
    final CountDownLatch latch = new CountDownLatch(10);
    final List<String> received = Collections.synchronizedList(new ArrayList<>());

    @RqueueListener(
        value = "multi",
        mode = QueueType.STREAM,
        consumerName = "rebuild",
        partitionCount = "4")
    void onMessage(String payload) {
      received.add(payload);
      latch.countDown();
    }
  }
}
