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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.atMostOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.github.sonus21.rqueue.config.RqueueConfig;
import com.github.sonus21.rqueue.models.db.QueueConfig;
import com.github.sonus21.rqueue.nats.NatsUnitTest;
import com.github.sonus21.rqueue.nats.internal.NatsProvisioner;
import com.github.sonus21.rqueue.nats.kv.NatsKvBuckets;
import com.github.sonus21.rqueue.serdes.RqueueSerDes;
import io.nats.client.JetStreamApiException;
import io.nats.client.KeyValue;
import io.nats.client.api.KeyValueEntry;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link NatsRqueueSystemConfigDao}: cache behaviour, KV CRUD, scan-by-id, and
 * exception swallowing.
 */
@NatsUnitTest
class NatsRqueueSystemConfigDaoTest {

  private NatsProvisioner provisioner;
  private RqueueSerDes serdes;
  private KeyValue kv;
  private KeyValue index;
  private static final String INDEX_KEY = "custom__queues";
  private NatsRqueueSystemConfigDao dao;

  @BeforeEach
  void setUp() throws IOException, JetStreamApiException {
    provisioner = mock(NatsProvisioner.class);
    serdes = mock(RqueueSerDes.class);
    kv = mock(KeyValue.class);
    when(provisioner.ensureKv(anyString(), nullable(Duration.class))).thenReturn(kv);
    index = mock(KeyValue.class);
    when(provisioner.ensureKv(eq(NatsKvBuckets.SYSTEM_CONFIG), nullable(Duration.class)))
        .thenReturn(index);
    RqueueConfig config = mock(RqueueConfig.class);
    when(config.getQueuesKey()).thenReturn("custom::queues");
    dao = new NatsRqueueSystemConfigDao(provisioner, serdes, config);
  }

  private QueueConfig config(String id, String name) {
    return QueueConfig.builder().id(id).name(name).queueName(name).build();
  }

  private static KeyValueEntry entry(byte[] value) {
    return mock(
        KeyValueEntry.class, inv -> "getValue".equals(inv.getMethod().getName()) ? value : null);
  }

  @Test
  void getQueueNamesReadsOnlyConfiguredIndexKey() throws IOException, JetStreamApiException {
    byte[] value = {1};
    when(index.get(INDEX_KEY)).thenReturn(entry(value));
    when(serdes.deserialize(value, String[].class)).thenReturn(new String[] {"queue-a", "queue#b"});
    assertEquals(Arrays.asList("queue-a", "queue#b"), dao.getQueueNames());
    verifyNoInteractions(kv);
  }

  @Test
  void getQueueNamesMissingIndexReturnsEmpty() {
    assertTrue(dao.getQueueNames().isEmpty());
  }

  @Test
  void getQueueNamesIoFailureReturnsEmpty() throws IOException, JetStreamApiException {
    when(index.get(INDEX_KEY)).thenThrow(new IOException("kv down"));
    assertTrue(dao.getQueueNames().isEmpty());
  }

  @Test
  void registerQueueNamesCreatesIndex() throws IOException, JetStreamApiException {
    byte[] value = {1};
    when(serdes.serialize(new String[] {"queue-a", "queue#b"})).thenReturn(value);
    dao.registerQueueNames(Arrays.asList("queue-a", "queue#b", "queue-a"));
    verify(index).create(INDEX_KEY, value);
    verifyNoInteractions(kv);
  }

  private KeyValueEntry indexEntry(byte[] value, long revision) {
    KeyValueEntry entry = entry(value);
    when(entry.getRevision()).thenReturn(revision);
    return entry;
  }

  @Test
  void registerQueueNamesMergesAndRetriesRevisionConflict()
      throws IOException, JetStreamApiException {
    byte[] old = {1}, newer = {2}, firstMerge = {3}, secondMerge = {4};
    KeyValueEntry oldEntry = indexEntry(old, 10);
    KeyValueEntry newEntry = indexEntry(newer, 11);
    when(index.get(INDEX_KEY)).thenReturn(oldEntry, newEntry);
    when(serdes.deserialize(old, String[].class)).thenReturn(new String[] {"queue-a"});
    when(serdes.deserialize(newer, String[].class)).thenReturn(new String[] {"queue-a", "queue-c"});
    when(serdes.serialize(new String[] {"queue-a", "queue-b"})).thenReturn(firstMerge);
    when(serdes.serialize(new String[] {"queue-a", "queue-c", "queue-b"})).thenReturn(secondMerge);
    JetStreamApiException conflict = mock(JetStreamApiException.class);
    when(conflict.getApiErrorCode()).thenReturn(10071);
    when(index.update(INDEX_KEY, firstMerge, 10)).thenThrow(conflict);

    dao.registerQueueNames(Collections.singletonList("queue-b"));

    verify(index).update(INDEX_KEY, secondMerge, 11);
  }

  @Test
  void registerQueueNamesRetriesConcurrentCreation() throws IOException, JetStreamApiException {
    byte[] other = {1}, merged = {2}, initial = {3};
    KeyValueEntry otherEntry = indexEntry(other, 2);
    when(index.get(INDEX_KEY)).thenReturn(null, otherEntry);
    when(serdes.deserialize(other, String[].class)).thenReturn(new String[] {"queue-a"});
    when(serdes.serialize(new String[] {"queue-b"})).thenReturn(initial);
    when(serdes.serialize(new String[] {"queue-a", "queue-b"})).thenReturn(merged);
    JetStreamApiException conflict = mock(JetStreamApiException.class);
    when(conflict.getApiErrorCode()).thenReturn(10071);
    when(index.create(INDEX_KEY, initial)).thenThrow(conflict);

    dao.registerQueueNames(Collections.singletonList("queue-b"));

    verify(index).update(INDEX_KEY, merged, 2);
  }

  @Test
  void registrationStopsOnNonConflictApiErrors() throws Exception {
    byte[] initial = {1};
    when(serdes.serialize(new String[] {"orders"})).thenReturn(initial);
    var denied = mock(JetStreamApiException.class);
    when(denied.getApiErrorCode()).thenReturn(10039);
    when(index.create(INDEX_KEY, initial)).thenThrow(denied);

    var failure =
        assertThrows(IllegalStateException.class, () -> dao.registerQueueNames(List.of("orders")));
    assertSame(denied, failure.getCause());
    verify(index).create(INDEX_KEY, initial);
  }

  @Test
  void persistentRevisionConflictsStopAtTheRetryLimit() throws Exception {
    byte[] initial = {1};
    when(serdes.serialize(new String[] {"orders"})).thenReturn(initial);
    var conflict = mock(JetStreamApiException.class);
    when(conflict.getApiErrorCode()).thenReturn(10071);
    when(index.create(INDEX_KEY, initial)).thenThrow(conflict);

    var failure =
        assertThrows(IllegalStateException.class, () -> dao.registerQueueNames(List.of("orders")));
    assertTrue(failure.getMessage().contains("retry limit"));
    verify(index, times(100)).get(INDEX_KEY);
    verify(index, times(100)).create(INDEX_KEY, initial);
  }

  @Test
  void registerQueueNamesAlreadyPresentDoesNotWrite() throws IOException, JetStreamApiException {
    byte[] value = {1};
    when(index.get(INDEX_KEY)).thenReturn(entry(value));
    when(serdes.deserialize(value, String[].class)).thenReturn(new String[] {"queue-a"});
    dao.registerQueueNames(Collections.singletonList("queue-a"));
    verify(index, never()).create(anyString(), any(byte[].class));
    verify(index, never())
        .update(anyString(), any(byte[].class), org.mockito.ArgumentMatchers.anyLong());
  }

  @Test
  void registerQueueNamesDoesNotHideIoFailure() throws IOException, JetStreamApiException {
    when(index.get(INDEX_KEY)).thenThrow(new IOException("kv down"));
    assertThrows(
        IllegalStateException.class,
        () -> dao.registerQueueNames(Collections.singletonList("queue-a")));
  }

  @Test
  void registerQueueNamesEmptyDoesNotAccessStorage() {
    dao.registerQueueNames(Collections.emptyList());
    verifyNoInteractions(index, kv);
  }

  // ---- getConfigByName (cached) ------------------------------------

  @Test
  void getConfigByName_cacheMiss_loadsFromKv() throws IOException, JetStreamApiException {
    QueueConfig cfg = config("id-1", "orders");
    byte[] bytes = "{}".getBytes();
    when(kv.get("orders")).thenReturn(entry(bytes));
    when(serdes.deserialize(bytes, QueueConfig.class)).thenReturn(cfg);

    QueueConfig result = dao.getConfigByName("orders");

    assertNotNull(result);
    assertEquals("orders", result.getName());
  }

  @Test
  void getConfigByName_cacheHit_skipsKv() throws IOException, JetStreamApiException {
    QueueConfig cfg = config("id-1", "orders");
    byte[] bytes = "{}".getBytes();
    when(kv.get("orders")).thenReturn(entry(bytes));
    when(serdes.deserialize(bytes, QueueConfig.class)).thenReturn(cfg);

    dao.getConfigByName("orders"); // primes cache
    dao.getConfigByName("orders"); // should hit cache

    verify(kv, atMostOnce()).get("orders");
  }

  @Test
  void getConfigByName_cached_false_bypassesCache() throws IOException, JetStreamApiException {
    QueueConfig cfg = config("id-1", "orders");
    byte[] bytes = "{}".getBytes();
    when(kv.get("orders")).thenReturn(entry(bytes));
    when(serdes.deserialize(bytes, QueueConfig.class)).thenReturn(cfg);

    dao.getConfigByName("orders"); // primes cache
    dao.getConfigByName("orders", false); // bypasses cache, hits kv again

    verify(kv, times(2)).get("orders");
  }

  @Test
  void getConfigByName_miss_returnsNull() throws IOException, JetStreamApiException {
    when(kv.get(anyString())).thenReturn(null);
    assertNull(dao.getConfigByName("no-such"));
  }

  @Test
  void getConfigByName_ioException_returnsNull() throws IOException, JetStreamApiException {
    when(kv.get(anyString())).thenThrow(new IOException("network error"));
    assertNull(dao.getConfigByName("orders"));
  }

  // ---- getQConfig --------------------------------------------------

  @Test
  void getQConfig_cacheHit_returnsFromCache()
      throws IOException, JetStreamApiException, InterruptedException {
    QueueConfig cfg = config("id-1", "orders");
    byte[] bytes = "{}".getBytes();
    when(kv.get("orders")).thenReturn(entry(bytes));
    when(serdes.deserialize(bytes, QueueConfig.class)).thenReturn(cfg);

    dao.getConfigByName("orders"); // primes cache with name="orders", id="id-1"
    QueueConfig result = dao.getQConfig("id-1", true);

    assertNotNull(result);
    assertEquals("id-1", result.getId());
    // should not scan kv since cache hit
    verify(kv, atMostOnce()).get(anyString());
  }

  @Test
  void getQConfig_cacheMiss_scansKv()
      throws IOException, JetStreamApiException, InterruptedException {
    QueueConfig cfg = config("id-1", "orders");
    byte[] bytes = "{}".getBytes();
    when(kv.keys()).thenReturn(Collections.singletonList("orders"));
    when(kv.get("orders")).thenReturn(entry(bytes));
    when(serdes.deserialize(bytes, QueueConfig.class)).thenReturn(cfg);

    QueueConfig result = dao.getQConfig("id-1", false);

    assertNotNull(result);
    assertEquals("id-1", result.getId());
  }

  @Test
  void getQConfig_nullId_returnsNull() {
    assertNull(dao.getQConfig(null, false));
  }

  @Test
  void getQConfig_scanInterrupted_setsInterruptFlag()
      throws IOException, JetStreamApiException, InterruptedException {
    when(kv.keys()).thenThrow(new InterruptedException("interrupted"));

    dao.getQConfig("id-1", false);

    assertTrue(Thread.currentThread().isInterrupted());
    Thread.interrupted(); // clear
  }

  @Test
  void getQConfig_ioException_returnsNull()
      throws IOException, JetStreamApiException, InterruptedException {
    when(kv.keys()).thenThrow(new IOException("kv down"));
    assertNull(dao.getQConfig("id-x", false));
  }

  // ---- getConfigByNames / findAllQConfig ---------------------------

  @Test
  void getConfigByNames_returnsAllFound() throws IOException, JetStreamApiException {
    QueueConfig c1 = config("id-1", "q1");
    QueueConfig c2 = config("id-2", "q2");
    byte[] bytes = "{}".getBytes();
    when(kv.get("q1")).thenReturn(entry(bytes));
    when(kv.get("q2")).thenReturn(entry(bytes));
    when(serdes.deserialize(bytes, QueueConfig.class)).thenReturn(c1).thenReturn(c2);

    List<QueueConfig> result = dao.getConfigByNames(Arrays.asList("q1", "q2"));

    assertEquals(2, result.size());
  }

  @Test
  void getConfigByNames_emptyList_returnsEmpty() {
    assertTrue(dao.getConfigByNames(Collections.emptyList()).isEmpty());
  }

  @Test
  void findAllQConfig_returnsMatchingById()
      throws IOException, JetStreamApiException, InterruptedException {
    QueueConfig cfg = config("id-1", "orders");
    byte[] bytes = "{}".getBytes();
    when(kv.keys()).thenReturn(Collections.singletonList("orders"));
    when(kv.get("orders")).thenReturn(entry(bytes));
    when(serdes.deserialize(bytes, QueueConfig.class)).thenReturn(cfg);

    List<QueueConfig> result = dao.findAllQConfig(Collections.singletonList("id-1"));

    assertEquals(1, result.size());
  }

  // ---- saveQConfig -------------------------------------------------

  @Test
  void saveQConfig_putsToKvAndCaches() throws IOException, JetStreamApiException {
    QueueConfig cfg = config("id-1", "orders");
    when(serdes.serialize(cfg)).thenReturn("{}".getBytes());

    dao.saveQConfig(cfg);

    verify(kv, times(1)).put(eq("orders"), any(byte[].class));
    // now it should be in cache
    when(kv.get(anyString())).thenReturn(null); // prove kv is NOT consulted
    QueueConfig cached = dao.getConfigByName("orders");
    assertNotNull(cached);
    verify(kv, never()).get(anyString());
  }

  @Test
  void saveQConfig_ioException_isSwallowed() throws IOException, JetStreamApiException {
    QueueConfig cfg = config("id-1", "orders");
    when(serdes.serialize(cfg)).thenReturn("{}".getBytes());
    doThrow(new IOException("kv down")).when(kv).put(anyString(), any(byte[].class));

    dao.saveQConfig(cfg); // must not throw
  }

  @Test
  void saveAllQConfig_savesEach() throws IOException, JetStreamApiException {
    QueueConfig c1 = config("id-1", "q1");
    QueueConfig c2 = config("id-2", "q2");
    when(serdes.serialize(c1)).thenReturn("{}".getBytes());
    when(serdes.serialize(c2)).thenReturn("{}".getBytes());

    dao.saveAllQConfig(Arrays.asList(c1, c2));

    verify(kv).put(eq("q1"), any(byte[].class));
    verify(kv).put(eq("q2"), any(byte[].class));
  }

  // ---- clearCacheByName -------------------------------------------

  @Test
  void clearCacheByName_evictsEntry() throws IOException, JetStreamApiException {
    QueueConfig cfg = config("id-1", "orders");
    byte[] bytes = "{}".getBytes();
    when(kv.get("orders")).thenReturn(entry(bytes));
    when(serdes.deserialize(bytes, QueueConfig.class)).thenReturn(cfg);

    dao.getConfigByName("orders"); // prime cache
    dao.clearCacheByName("orders");

    // now getConfigByName must re-fetch from kv
    dao.getConfigByName("orders");
    verify(kv, times(2)).get("orders");
  }

  @Test
  void clearCacheByName_nonExistentKey_isNoOp() {
    dao.clearCacheByName("ghost"); // must not throw
  }
}
