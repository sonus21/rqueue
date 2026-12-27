/*
 * Copyright (c) 2026 Sonu Kumar
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * You may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.sonus21.rqueue.nats.dao;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.sonus21.rqueue.config.RqueueConfig;
import com.github.sonus21.rqueue.models.db.QueueConfig;
import com.github.sonus21.rqueue.nats.AbstractJetStreamIT;
import com.github.sonus21.rqueue.nats.RqueueNatsConfig;
import com.github.sonus21.rqueue.nats.internal.NatsProvisioner;
import com.github.sonus21.rqueue.nats.kv.NatsKvBuckets;
import com.github.sonus21.rqueue.serdes.RqJacksonSerDes;
import com.github.sonus21.rqueue.serdes.SerializationUtils;
import io.nats.client.JetStreamApiException;
import io.nats.client.KeyValueManagement;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Round-trip exercise for {@link NatsRqueueSystemConfigDao} against a real JetStream KV. */
class NatsRqueueSystemConfigDaoIT extends AbstractJetStreamIT {

  private NatsRqueueSystemConfigDao dao;

  @BeforeEach
  void freshBucket() throws IOException, JetStreamApiException {
    KeyValueManagement kvm = connection.keyValueManagement();
    try {
      kvm.delete("rqueue-queue-config");
    } catch (JetStreamApiException notFound) {
      // first run
    }
    try {
      kvm.delete(NatsKvBuckets.SYSTEM_CONFIG);
    } catch (JetStreamApiException notFound) {
      // first run
    }
    NatsProvisioner provisioner = new NatsProvisioner(
        connection, connection.jetStreamManagement(), RqueueNatsConfig.defaults());
    dao = new NatsRqueueSystemConfigDao(
        provisioner,
        new RqJacksonSerDes(SerializationUtils.getObjectMapper()),
        config("custom::queues"));
  }

  private RqueueConfig config(String key) {
    RqueueConfig config = mock(RqueueConfig.class);
    when(config.getQueuesKey()).thenReturn(key);
    return config;
  }

  private QueueConfig sample(String id, String name) {
    QueueConfig c = new QueueConfig();
    c.setId(id);
    c.setName(name);
    c.setQueueName(name);
    c.setNumRetry(3);
    c.setVisibilityTimeout(30_000L);
    return c;
  }

  @Test
  void queueDiscoveryIncludesOtherApplicationsAndOriginalNames() throws IOException {
    NatsProvisioner dashboardProvisioner = new NatsProvisioner(
        connection, connection.jetStreamManagement(), RqueueNatsConfig.defaults());
    NatsRqueueSystemConfigDao dashboard = new NatsRqueueSystemConfigDao(
        dashboardProvisioner,
        new RqJacksonSerDes(SerializationUtils.getObjectMapper()),
        config("custom::queues"));
    assertEquals(Collections.emptyList(), dashboard.getQueueNames());

    QueueConfig partitioned = sample("app-a", "queue-a");
    partitioned.setPartitionCount(4);
    dao.saveQConfig(partitioned);
    dao.registerQueueNames(Collections.singletonList("queue-a"));
    assertEquals(4, dashboard.getConfigByName("queue-a").getPartitionCount());
    assertEquals(Collections.singletonList("queue-a"), dashboard.getQueueNames());
    dao.saveQConfig(sample("app-b", "queue#b"));
    dao.registerQueueNames(Collections.singletonList("queue#b"));
    assertEquals(0, dashboard.getConfigByName("queue#b").getPartitionCount());
    assertEquals(
        new HashSet<>(Arrays.asList("queue-a", "queue#b")),
        new HashSet<>(dashboard.getQueueNames()));
  }

  @Test
  void concurrentRegistrationsPreserveEveryQueueAndRespectPrefix() throws Exception {
    NatsProvisioner provisioner = new NatsProvisioner(
        connection, connection.jetStreamManagement(), RqueueNatsConfig.defaults());
    NatsRqueueSystemConfigDao otherWorker = new NatsRqueueSystemConfigDao(
        provisioner,
        new RqJacksonSerDes(SerializationUtils.getObjectMapper()),
        config("custom::queues"));
    ExecutorService executor = Executors.newFixedThreadPool(8);
    CountDownLatch start = new CountDownLatch(1);
    List<Future<?>> writes = new ArrayList<>();
    Set<String> expected = new HashSet<>();
    try {
      for (int i = 0; i < 24; i++) {
        String name = "queue-" + i;
        expected.add(name);
        NatsRqueueSystemConfigDao worker = i % 2 == 0 ? dao : otherWorker;
        writes.add(executor.submit(() -> {
          start.await();
          worker.registerQueueNames(Collections.singletonList(name));
          return null;
        }));
      }
      start.countDown();
      for (Future<?> write : writes) {
        write.get(15, TimeUnit.SECONDS);
      }
      assertEquals(expected, new HashSet<>(dao.getQueueNames()));
      NatsRqueueSystemConfigDao separateNamespace = new NatsRqueueSystemConfigDao(
          provisioner,
          new RqJacksonSerDes(SerializationUtils.getObjectMapper()),
          config("other::queues"));
      assertEquals(Collections.emptyList(), separateNamespace.getQueueNames());
      separateNamespace.registerQueueNames(Collections.singletonList("isolated-queue"));
      assertEquals(Collections.singletonList("isolated-queue"), separateNamespace.getQueueNames());
      assertEquals(expected, new HashSet<>(dao.getQueueNames()));
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void saveAndGetByName() {
    QueueConfig c = sample("id-1", "orders");
    dao.saveQConfig(c);

    QueueConfig back = dao.getConfigByName("orders", false);
    assertNotNull(back);
    assertEquals("id-1", back.getId());
    assertEquals("orders", back.getName());
    assertEquals(3, back.getNumRetry());
    assertEquals(30_000L, back.getVisibilityTimeout());
  }

  @Test
  void getByNameMissingReturnsNull() {
    assertNull(dao.getConfigByName("never-saved", false));
  }

  @Test
  void cachedReadDoesNotRoundtripJetStream() {
    QueueConfig c = sample("id-2", "cached-q");
    dao.saveQConfig(c);
    // First read primes the cache; second hits cache.
    QueueConfig first = dao.getConfigByName("cached-q");
    QueueConfig second = dao.getConfigByName("cached-q");
    assertNotNull(first);
    assertEquals(first, second);

    dao.clearCacheByName("cached-q");
    QueueConfig third = dao.getConfigByName("cached-q");
    assertNotNull(third);
    assertEquals("cached-q", third.getName());
  }

  @Test
  void saveAllAndGetByNames() {
    dao.saveAllQConfig(Arrays.asList(sample("a", "qa"), sample("b", "qb"), sample("c", "qc")));
    List<QueueConfig> got = dao.getConfigByNames(Arrays.asList("qa", "qb", "missing"));
    assertEquals(2, got.size());
  }

  @Test
  void getQConfigByIdScan() {
    dao.saveAllQConfig(Arrays.asList(sample("alpha", "q1"), sample("beta", "q2")));
    QueueConfig found = dao.getQConfig("beta", false);
    assertNotNull(found);
    assertEquals("q2", found.getName());
  }

  @Test
  void sanitizationLetsNamesWithIllegalCharsRoundTrip() {
    // Note: name is preserved on the QueueConfig itself; only the KV key is sanitized.
    QueueConfig c = sample("id-x", "queue#with$weird:chars");
    dao.saveQConfig(c);
    QueueConfig back = dao.getConfigByName("queue#with$weird:chars", false);
    assertNotNull(back);
    assertEquals("id-x", back.getId());
  }
}
