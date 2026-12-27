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

package com.github.sonus21.rqueue.core.impl;

import com.github.sonus21.rqueue.core.EndpointRegistry;
import com.github.sonus21.rqueue.core.RqueueEndpointManager;
import com.github.sonus21.rqueue.core.RqueueMessageIdGenerator;
import com.github.sonus21.rqueue.core.RqueueMessageTemplate;
import com.github.sonus21.rqueue.dao.RqueueSystemConfigDao;
import com.github.sonus21.rqueue.enums.QueueType;
import com.github.sonus21.rqueue.exception.QueueDoesNotExist;
import com.github.sonus21.rqueue.listener.QueueDetail;
import com.github.sonus21.rqueue.models.db.QueueConfig;
import com.github.sonus21.rqueue.models.request.PauseUnpauseQueueRequest;
import com.github.sonus21.rqueue.models.response.BaseResponse;
import com.github.sonus21.rqueue.service.RqueueUtilityService;
import com.github.sonus21.rqueue.utils.Constants;
import com.github.sonus21.rqueue.utils.PriorityUtils;
import com.github.sonus21.rqueue.utils.Validator;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.converter.MessageConverter;
import org.springframework.util.CollectionUtils;

public class RqueueEndpointManagerImpl extends BaseMessageSender implements RqueueEndpointManager {

  @Autowired
  private RqueueUtilityService rqueueUtilityService;

  @Autowired
  private RqueueSystemConfigDao rqueueSystemConfigDao;

  public RqueueEndpointManagerImpl(
      RqueueMessageTemplate messageTemplate,
      com.github.sonus21.rqueue.core.spi.MessageBroker messageBroker,
      MessageConverter messageConverter,
      MessageHeaders messageHeaders) {
    this(
        messageTemplate,
        messageBroker,
        messageConverter,
        messageHeaders,
        new UuidV4RqueueMessageIdGenerator());
  }

  public RqueueEndpointManagerImpl(
      RqueueMessageTemplate messageTemplate,
      com.github.sonus21.rqueue.core.spi.MessageBroker messageBroker,
      MessageConverter messageConverter,
      MessageHeaders messageHeaders,
      RqueueMessageIdGenerator messageIdGenerator) {
    super(messageTemplate, messageBroker, messageConverter, messageHeaders, messageIdGenerator);
  }

  @Override
  public void registerQueue(String name, QueueType type, String... priorities) {
    registerQueueInternal(name, type, 0, priorities);
  }

  @Override
  public void registerQueue(String name, QueueType type, int partitionCount) {
    if (partitionCount < 1) {
      throw new IllegalArgumentException("partitionCount must be a positive integer");
    }
    if (!messageBroker.supportsPartitioning()) {
      throw new IllegalStateException("Broker does not support partitionCount for queue " + name);
    }
    registerQueueInternal(name, type, partitionCount);
  }

  @Override
  public boolean isQueueRegistered(String queueName) {
    try {
      EndpointRegistry.get(queueName);
      return true;
    } catch (QueueDoesNotExist e) {
      return false;
    }
  }

  @Override
  public List<QueueDetail> getQueueConfig(String queueName) {
    QueueDetail queueDetail = EndpointRegistry.get(queueName);
    Map<String, Integer> priorityMap = queueDetail.getPriority();
    if (CollectionUtils.isEmpty(priorityMap)) {
      return Collections.singletonList(queueDetail);
    }
    Map<String, Integer> localPriorityMap = new HashMap<>(priorityMap);
    localPriorityMap.remove(Constants.DEFAULT_PRIORITY_KEY);
    List<QueueDetail> queueDetails = new ArrayList<>();
    queueDetails.add(queueDetail);
    for (String priority : localPriorityMap.keySet()) {
      queueDetails.add(
          EndpointRegistry.get(PriorityUtils.getQueueNameForPriority(queueName, priority)));
    }
    return queueDetails;
  }

  @Override
  public boolean pauseUnpauseQueue(String queueName, boolean pause) {
    Validator.validateQueue(queueName);
    PauseUnpauseQueueRequest request = new PauseUnpauseQueueRequest(pause);
    request.setName(queueName);
    BaseResponse response = rqueueUtilityService.pauseUnpauseQueue(request);
    return response.getCode() == 0;
  }

  @Override
  public boolean pauseUnpauseQueue(String queueName, String priority, boolean pause) {
    Validator.validateQueue(queueName);
    Validator.validatePriority(priority);
    PauseUnpauseQueueRequest request = new PauseUnpauseQueueRequest(pause);
    request.setName(PriorityUtils.getQueueNameForPriority(queueName, priority));
    BaseResponse response = rqueueUtilityService.pauseUnpauseQueue(request);
    return response.getCode() == 0;
  }

  @Override
  public boolean isQueuePaused(String queueName) {
    Validator.validateQueue(queueName);
    QueueConfig queueConfig = rqueueSystemConfigDao.getConfigByName(queueName, false);
    if (queueConfig == null) {
      throw new IllegalStateException("QueueConfig does not exist, is this new queue?");
    }
    return queueConfig.isPaused();
  }

  @Override
  public boolean isQueuePaused(String queueName, String priority) {
    Validator.validateQueue(queueName);
    Validator.validatePriority(priority);
    String name = PriorityUtils.getQueueNameForPriority(queueName, priority);
    QueueConfig queueConfig = rqueueSystemConfigDao.getConfigByName(name, false);
    if (queueConfig == null) {
      throw new IllegalStateException("QueueConfig does not exist, is this new queue?");
    }
    return queueConfig.isPaused();
  }
}
