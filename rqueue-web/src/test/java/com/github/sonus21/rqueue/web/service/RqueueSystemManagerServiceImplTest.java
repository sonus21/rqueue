/*
 * Copyright (c) 2020-2026 Sonu Kumar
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

package com.github.sonus21.rqueue.web.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.github.sonus21.TestBase;
import com.github.sonus21.rqueue.CoreUnitTest;
import com.github.sonus21.rqueue.config.RqueueConfig;
import com.github.sonus21.rqueue.core.EndpointRegistry;
import com.github.sonus21.rqueue.dao.RqueueStringDao;
import com.github.sonus21.rqueue.dao.RqueueSystemConfigDao;
import com.github.sonus21.rqueue.listener.QueueDetail;
import com.github.sonus21.rqueue.models.db.QueueConfig;
import com.github.sonus21.rqueue.models.event.RqueueBootstrapEvent;
import com.github.sonus21.rqueue.service.RqueueMessageMetadataService;
import com.github.sonus21.rqueue.utils.TestUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

@CoreUnitTest
class RqueueSystemManagerServiceImplTest extends TestBase {

  private final String slowQueue = "slow-queue";
  private final String fastQueue = "fast-queue";
  private final String normalQueue = "normal-queue";
  private final QueueDetail slowQueueDetail = TestUtils.createQueueDetail(slowQueue);
  private final QueueConfig slowQueueConfig = slowQueueDetail.toConfig();
  private final QueueDetail fastQueueDetail =
      TestUtils.createQueueDetail(fastQueue, 3, 200000L, "fast-dlq");
  private final QueueConfig fastQueueConfig = fastQueueDetail.toConfig();
  private final QueueDetail normalQueueDetail =
      TestUtils.createQueueDetail(normalQueue, 3, 100000L, "normal-dlq");

  @Mock
  private RqueueStringDao rqueueStringDao;

  @Mock
  private RqueueSystemConfigDao rqueueSystemConfigDao;

  @Mock
  private RqueueConfig rqueueConfig;

  @Mock
  private RqueueMessageMetadataService rqueueMessageMetadataService;

  private RqueueSystemManagerServiceImpl rqueueSystemManagerService;

  @BeforeEach
  public void init() {
    MockitoAnnotations.openMocks(this);
    EndpointRegistry.delete();
    rqueueSystemManagerService = new RqueueSystemManagerServiceImpl(
        rqueueConfig, rqueueSystemConfigDao, rqueueMessageMetadataService, rqueueStringDao);
    slowQueueConfig.setId(TestUtils.getQueueConfigKey(slowQueue));
    fastQueueConfig.setId(TestUtils.getQueueConfigKey(fastQueue));
    EndpointRegistry.register(slowQueueDetail);
    EndpointRegistry.register(fastQueueDetail);
  }

  @Test
  void onApplicationEventStop() {
    RqueueBootstrapEvent event = new RqueueBootstrapEvent("Container", false);
    rqueueSystemManagerService.onApplicationEvent(event);
    verifyNoInteractions(rqueueStringDao);
    verifyNoInteractions(rqueueSystemConfigDao);
  }

  @Test
  void onApplicationEventStartEmpty() {
    EndpointRegistry.delete();
    RqueueBootstrapEvent event = new RqueueBootstrapEvent("Container", true);
    rqueueSystemManagerService.onApplicationEvent(event);
    verifyNoInteractions(rqueueStringDao);
    verifyNoInteractions(rqueueSystemConfigDao);
  }

  @Test
  void sharedRedisDiscoversQueuesFromMultipleApplications() {
    Set<String> sharedQueues = new HashSet<>();
    String[] localQueues = EndpointRegistry.getActiveQueueDetails().stream()
        .map(QueueDetail::getName)
        .toArray(String[]::new);
    doReturn("__rq::queues").when(rqueueConfig).getQueuesKey();
    doAnswer(invocation -> {
          sharedQueues.addAll(Arrays.asList(
              (String) invocation.getArgument(1), (String) invocation.getArgument(2)));
          return null;
        })
        .when(rqueueStringDao)
        .appendToSet("__rq::queues", localQueues);
    doAnswer(invocation -> {
          sharedQueues.add(invocation.getArgument(1));
          return null;
        })
        .when(rqueueStringDao)
        .appendToSet("__rq::queues", normalQueue);
    doAnswer(invocation -> new ArrayList<>(sharedQueues))
        .when(rqueueStringDao)
        .readFromSet("__rq::queues");

    RqueueBootstrapEvent startup = new RqueueBootstrapEvent("Container", true);
    rqueueSystemManagerService.onApplicationEvent(startup);

    // A second application contributes a different queue to the same Redis set.
    EndpointRegistry.delete();
    EndpointRegistry.register(normalQueueDetail);
    RqueueSystemManagerServiceImpl worker = new RqueueSystemManagerServiceImpl(
        rqueueConfig, rqueueSystemConfigDao, rqueueMessageMetadataService, rqueueStringDao);
    worker.onApplicationEvent(startup);

    // A dashboard with no listeners must still see queues from both applications.
    EndpointRegistry.delete();
    assertEquals(
        new HashSet<>(Arrays.asList(slowQueue, fastQueue, normalQueue)),
        new HashSet<>(rqueueSystemManagerService.getQueues()));
  }

  @Test
  void startupRegistersQueuesEvenWhenConfigsAreUnchanged() {
    doReturn("__rq::queues").when(rqueueConfig).getQueuesKey();
    doReturn(Arrays.asList(slowQueueConfig, fastQueueConfig))
        .when(rqueueSystemConfigDao)
        .findAllQConfig(anyCollection());
    rqueueSystemManagerService.onApplicationEvent(new RqueueBootstrapEvent("Container", true));
    verify(rqueueStringDao)
        .appendToSet(
            "__rq::queues",
            EndpointRegistry.getActiveQueueDetails().stream()
                .map(QueueDetail::getName)
                .toArray(String[]::new));
    verify(rqueueSystemConfigDao)
        .registerQueueNames(EndpointRegistry.getActiveQueueDetails().stream()
            .map(QueueDetail::getName)
            .collect(java.util.stream.Collectors.toList()));
    verify(rqueueSystemConfigDao, never()).saveAllQConfig(anyList());
  }

  @Test
  void startupBackfillsPartitionCountForExistingQueues() {
    EndpointRegistry.delete();
    QueueDetail payments = QueueDetail.builder()
        .name("payments")
        .queueName("payments")
        .partitionCount(4)
        .active(true)
        .priorityGroup("")
        .priority(Map.of())
        .concurrency(slowQueueDetail.getConcurrency())
        .scheduledQueueName("scheduled")
        .completedQueueName("completed")
        .build();
    EndpointRegistry.register(payments);
    QueueConfig current = payments.toConfig();
    assertEquals(4, current.getPartitionCount());
    QueueConfig legacy = current.toBuilder().partitionCount(0).build();
    doReturn(List.of(legacy)).when(rqueueSystemConfigDao).findAllQConfig(anyCollection());

    RqueueBootstrapEvent startup = new RqueueBootstrapEvent("Container", true);
    rqueueSystemManagerService.onApplicationEvent(startup);
    verify(rqueueSystemConfigDao).saveAllQConfig(List.of(current));
    assertEquals(4, legacy.getPartitionCount());
  }

  @Test
  void startupWithoutRedisPersistsConfigs() {
    rqueueSystemManagerService = new RqueueSystemManagerServiceImpl(
        rqueueConfig, rqueueSystemConfigDao, rqueueMessageMetadataService, null);
    rqueueSystemManagerService.onApplicationEvent(new RqueueBootstrapEvent("Container", true));
    verify(rqueueSystemConfigDao).saveAllQConfig(anyList());
    verifyNoInteractions(rqueueStringDao);
  }

  public void verifyConfigData(QueueConfig expectedConfig, QueueConfig queueConfig) {
    assertFalse(queueConfig.isDeleted());
    assertNull(queueConfig.getDeletedOn());
    assertNotNull(queueConfig.getCreatedOn());
    assertNotNull(queueConfig.getUpdatedOn());
    assertEquals(expectedConfig.getId(), queueConfig.getId());
    assertEquals(expectedConfig.getName(), queueConfig.getName());
    assertEquals(expectedConfig.getNumRetry(), queueConfig.getNumRetry());
    assertEquals(expectedConfig.getVisibilityTimeout(), queueConfig.getVisibilityTimeout());
    assertEquals(expectedConfig.getDeadLetterQueues(), queueConfig.getDeadLetterQueues());
  }

  @Test
  void onApplicationEventStartCreateAllQueueConfigs() {
    doAnswer(invocation -> {
          String name = invocation.getArgument(0);
          return "__rq::q-config::" + name;
        })
        .when(rqueueConfig)
        .getQueueConfigKey(anyString());
    RqueueBootstrapEvent event = new RqueueBootstrapEvent("Container", true);
    doAnswer(invocation -> {
          List<QueueConfig> queueConfigs = invocation.getArgument(0);
          assertEquals(2, queueConfigs.size());
          int slowId = 0, fastId = 1;
          if (queueConfigs.get(0).getName().equals(fastQueue)) {
            fastId = 0;
            slowId = 1;
          }
          QueueConfig fastQueueConfigToBeSaved = queueConfigs.get(fastId);
          QueueConfig slowQueueConfigToBeSaved = queueConfigs.get(slowId);
          verifyConfigData(fastQueueConfig, fastQueueConfigToBeSaved);
          verifyConfigData(slowQueueConfig, slowQueueConfigToBeSaved);
          return null;
        })
        .when(rqueueSystemConfigDao)
        .saveAllQConfig(anyList());
    rqueueSystemManagerService.onApplicationEvent(event);
  }

  @Test
  void onApplicationEventStartCreateAndUpdateQueueConfigs() {
    RqueueBootstrapEvent event = new RqueueBootstrapEvent("Container", true);
    EndpointRegistry.register(normalQueueDetail);
    doAnswer(invocation -> {
          String name = invocation.getArgument(0);
          return "__rq::q-config::" + name;
        })
        .when(rqueueConfig)
        .getQueueConfigKey(anyString());
    QueueConfig fastQueueConfig = TestUtils.createQueueConfig(
        fastQueue, fastQueueDetail.getNumRetry(), fastQueueDetail.getVisibilityTimeout(), null);
    doReturn(Arrays.asList(slowQueueConfig, fastQueueConfig))
        .when(rqueueSystemConfigDao)
        .findAllQConfig(anyCollection());

    QueueConfig expectedFastQueueConfig = TestUtils.createQueueConfig(
        fastQueue,
        fastQueueDetail.getNumRetry(),
        fastQueueDetail.getVisibilityTimeout(),
        fastQueueDetail.getDeadLetterQueueName());
    QueueConfig normalQueueConfig = TestUtils.createQueueConfig(
        normalQueue,
        normalQueueDetail.getNumRetry(),
        normalQueueDetail.getVisibilityTimeout(),
        normalQueueDetail.getDeadLetterQueueName());

    doAnswer(invocation -> {
          List<QueueConfig> queueConfigs = invocation.getArgument(0);
          assertEquals(2, queueConfigs.size());
          int normalId = 0, fastId = 1;
          if (queueConfigs.get(0).getName().equals(fastQueue)) {
            fastId = 0;
            normalId = 1;
          }
          QueueConfig fastQueueConfigToBeSaved = queueConfigs.get(fastId);
          QueueConfig normalQueueConfigToBeSaved = queueConfigs.get(normalId);
          verifyConfigData(expectedFastQueueConfig, fastQueueConfigToBeSaved);
          verifyConfigData(normalQueueConfig, normalQueueConfigToBeSaved);
          return null;
        })
        .when(rqueueSystemConfigDao)
        .saveAllQConfig(anyList());
    rqueueSystemManagerService.onApplicationEvent(event);
  }
}
