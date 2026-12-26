/*
 * Copyright (c) 2021-2026 Sonu Kumar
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

import static com.github.sonus21.rqueue.utils.Validator.*;

import com.github.sonus21.rqueue.core.EndpointRegistry;
import com.github.sonus21.rqueue.core.ReactiveRqueueMessageEnqueuer;
import com.github.sonus21.rqueue.core.RqueueMessage;
import com.github.sonus21.rqueue.core.RqueueMessageIdGenerator;
import com.github.sonus21.rqueue.core.RqueueMessageTemplate;
import com.github.sonus21.rqueue.core.spi.MessageBroker;
import com.github.sonus21.rqueue.core.support.RqueueMessageUtils;
import com.github.sonus21.rqueue.exception.DuplicateMessageException;
import com.github.sonus21.rqueue.listener.QueueDetail;
import com.github.sonus21.rqueue.utils.PriorityUtils;
import java.util.function.Function;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.converter.MessageConverter;
import reactor.core.publisher.Mono;

@Slf4j
public class ReactiveRqueueMessageEnqueuerImpl extends BaseMessageSender
    implements ReactiveRqueueMessageEnqueuer {

  public ReactiveRqueueMessageEnqueuerImpl(
      RqueueMessageTemplate messageTemplate,
      MessageBroker messageBroker,
      MessageConverter messageConverter,
      MessageHeaders messageHeaders) {
    this(
        messageTemplate,
        messageBroker,
        messageConverter,
        messageHeaders,
        new UuidV4RqueueMessageIdGenerator());
  }

  public ReactiveRqueueMessageEnqueuerImpl(
      RqueueMessageTemplate messageTemplate,
      MessageBroker messageBroker,
      MessageConverter messageConverter,
      MessageHeaders messageHeaders,
      RqueueMessageIdGenerator messageIdGenerator) {
    super(messageTemplate, messageBroker, messageConverter, messageHeaders, messageIdGenerator);
  }

  @SuppressWarnings("unchecked")
  private <T> Mono<T> pushReactiveMessage(
      EnvelopeBuilder builder,
      String queueName,
      String messageId,
      Object message,
      Integer retryCount,
      Long delayInMilliSecs,
      boolean isUnique,
      Function<RqueueMessage, Mono<T>> monoConverter) {
    QueueDetail queueDetail = EndpointRegistry.get(queueName);
    RqueueMessage rqueueMessage =
        buildEnvelope(builder, queueDetail, messageId, message, retryCount, delayInMilliSecs);
    try {
      Mono<Boolean> storeResult =
          (Mono<Boolean>) storeMessageMetadata(rqueueMessage, delayInMilliSecs, true, isUnique);
      return storeResult.flatMap(success -> {
        if (!Boolean.TRUE.equals(success)) {
          return Mono.error(new DuplicateMessageException(rqueueMessage.getId()));
        }
        Mono<Void> brokerMono;
        if (delayInMilliSecs == null
            || delayInMilliSecs <= com.github.sonus21.rqueue.utils.Constants.MIN_DELAY) {
          brokerMono = messageBroker.enqueueReactive(queueDetail, rqueueMessage);
        } else {
          brokerMono =
              messageBroker.enqueueWithDelayReactive(queueDetail, rqueueMessage, delayInMilliSecs);
        }
        return brokerMono.then(Mono.defer(() -> monoConverter.apply(rqueueMessage)));
      });
    } catch (Exception e) {
      log.error(
          "Failed to enqueue message [{}] to queue [{}]", rqueueMessage.getId(), queueName, e);
      return Mono.error(e);
    }
  }

  private void validateBasic(String queue, Object msg) {
    validateQueue(queue);
    validateMessage(msg);
  }

  private void validateWithId(String queue, String id, Object msg) {
    validateQueue(queue);
    validateMessageId(id);
    validateMessage(msg);
  }

  private Mono<String> pushReactiveMessage(
      String queueName, Object message, Integer retryCount, Long delayInMilliSecs) {
    return pushReactiveMessage(
        RqueueMessageUtils::buildMessage,
        queueName,
        null,
        message,
        retryCount,
        delayInMilliSecs,
        false,
        (rqueueMessage) -> Mono.just(rqueueMessage.getId()));
  }

  private Mono<Boolean> pushReactiveWithMessageId(
      String queueName,
      String messageId,
      Object message,
      Integer retryCount,
      Long delayInMilliSecs,
      boolean isUnique) {
    return pushReactiveMessage(
        RqueueMessageUtils::buildMessage,
        queueName,
        messageId,
        message,
        retryCount,
        delayInMilliSecs,
        isUnique,
        (rqueueMessage) -> Mono.just(Boolean.TRUE));
  }

  private Mono<String> pushReactivePeriodicMessage(
      String queueName, Object message, long periodInMilliSeconds) {
    return pushReactiveMessage(
        RqueueMessageUtils::buildPeriodicMessage,
        queueName,
        null,
        message,
        null,
        periodInMilliSeconds,
        false,
        (rqueueMessage) -> Mono.just(rqueueMessage.getId()));
  }

  private Mono<Boolean> pushReactivePeriodicMessageWithMessageId(
      String queueName, String messageId, Object message, long periodInMilliSeconds) {
    return pushReactiveMessage(
        RqueueMessageUtils::buildPeriodicMessage,
        queueName,
        messageId,
        message,
        null,
        periodInMilliSeconds,
        false,
        (rqueueMessage) -> Mono.just(Boolean.TRUE));
  }

  @Override
  public Mono<String> enqueueWithKey(String queueName, String partitionKey, Object message) {
    return enqueue(queueName, new KeyedMessage(partitionKey, message));
  }

  @Override
  public Mono<Boolean> enqueueWithKey(
      String queueName, String partitionKey, String messageId, Object message) {
    return enqueue(queueName, messageId, new KeyedMessage(partitionKey, message));
  }

  @Override
  public Mono<String> enqueueInWithKey(
      String queueName, String partitionKey, Object message, long delayInMilliSecs) {
    return enqueueIn(queueName, new KeyedMessage(partitionKey, message), delayInMilliSecs);
  }

  @Override
  public Mono<Boolean> enqueueInWithKey(
      String queueName,
      String partitionKey,
      String messageId,
      Object message,
      long delayInMilliSecs) {
    return enqueueIn(
        queueName, messageId, new KeyedMessage(partitionKey, message), delayInMilliSecs);
  }

  @Override
  public Mono<String> enqueuePeriodicWithKey(
      String queueName, String partitionKey, Object message, long period) {
    return enqueuePeriodic(queueName, new KeyedMessage(partitionKey, message), period);
  }

  @Override
  public Mono<Boolean> enqueuePeriodicWithKey(
      String queueName, String partitionKey, String messageId, Object message, long period) {
    return enqueuePeriodic(queueName, messageId, new KeyedMessage(partitionKey, message), period);
  }

  @Override
  public Mono<String> enqueueWithKeyAndRetry(
      String queueName, String partitionKey, Object message, int retryCount) {
    return enqueueWithRetry(queueName, new KeyedMessage(partitionKey, message), retryCount);
  }

  @Override
  public Mono<Boolean> enqueueWithKeyAndRetry(
      String queueName, String partitionKey, String messageId, Object message, int retryCount) {
    return enqueueWithRetry(
        queueName, messageId, new KeyedMessage(partitionKey, message), retryCount);
  }

  @Override
  public Mono<String> enqueue(String queueName, Object message) {
    validateBasic(queueName, message);
    return pushReactiveMessage(queueName, message, null, null);
  }

  @Override
  public Mono<Boolean> enqueue(String queueName, String messageId, Object message) {
    validateWithId(queueName, messageId, message);
    return pushReactiveWithMessageId(queueName, messageId, message, null, null, false);
  }

  @Override
  public Mono<Boolean> enqueueUnique(String queueName, String messageId, Object message) {
    validateWithId(queueName, messageId, message);
    return pushReactiveWithMessageId(queueName, messageId, message, null, null, true);
  }

  @Override
  public Mono<String> enqueueWithRetry(String queueName, Object message, int retryCount) {
    validateBasic(queueName, message);
    validateRetryCount(retryCount);
    return pushReactiveMessage(queueName, message, retryCount, null);
  }

  @Override
  public Mono<Boolean> enqueueWithRetry(
      String queueName, String messageId, Object message, int retryCount) {
    validateWithId(queueName, messageId, message);
    validateRetryCount(retryCount);
    return pushReactiveWithMessageId(queueName, messageId, message, retryCount, null, false);
  }

  @Override
  public Mono<String> enqueueWithPriority(String queueName, String priority, Object message) {
    validateQueue(queueName);
    validatePriority(priority);
    validateMessage(message);
    return pushReactiveMessage(
        PriorityUtils.getQueueNameForPriority(queueName, priority), message, null, null);
  }

  @Override
  public Mono<Boolean> enqueueWithPriority(
      String queueName, String priority, String messageId, Object message) {
    validateWithId(queueName, messageId, message);
    validatePriority(priority);
    return pushReactiveWithMessageId(
        PriorityUtils.getQueueNameForPriority(queueName, priority),
        messageId,
        message,
        null,
        null,
        false);
  }

  @Override
  public Mono<String> enqueueIn(String queueName, Object message, long delayInMilliSecs) {
    validateBasic(queueName, message);
    validateDelay(delayInMilliSecs);
    return pushReactiveMessage(queueName, message, null, delayInMilliSecs);
  }

  @Override
  public Mono<Boolean> enqueueIn(
      String queueName, String messageId, Object message, long delayInMilliSecs) {
    validateWithId(queueName, messageId, message);
    validateDelay(delayInMilliSecs);
    return pushReactiveWithMessageId(queueName, messageId, message, null, delayInMilliSecs, false);
  }

  @Override
  public Mono<Boolean> enqueueUniqueIn(
      String queueName, String messageId, Object message, long delayInMillisecond) {
    validateWithId(queueName, messageId, message);
    validateDelay(delayInMillisecond);
    return pushReactiveWithMessageId(queueName, messageId, message, null, delayInMillisecond, true);
  }

  @Override
  public Mono<String> enqueueInWithRetry(
      String queueName, Object message, int retryCount, long delayInMilliSecs) {
    validateBasic(queueName, message);
    validateRetryCount(retryCount);
    validateDelay(delayInMilliSecs);
    return pushReactiveMessage(queueName, message, retryCount, delayInMilliSecs);
  }

  @Override
  public Mono<Boolean> enqueueInWithRetry(
      String queueName, String messageId, Object message, int retryCount, long delayInMilliSecs) {
    validateWithId(queueName, messageId, message);
    validateRetryCount(retryCount);
    validateDelay(delayInMilliSecs);
    return pushReactiveWithMessageId(
        queueName, messageId, message, retryCount, delayInMilliSecs, false);
  }

  @Override
  public Mono<String> enqueuePeriodic(String queueName, Object message, long periodInMilliSeconds) {
    validateBasic(queueName, message);
    validatePeriod(periodInMilliSeconds);
    return pushReactivePeriodicMessage(queueName, message, periodInMilliSeconds);
  }

  @Override
  public Mono<Boolean> enqueuePeriodic(
      String queueName, String messageId, Object message, long periodInMilliSeconds) {
    validateWithId(queueName, messageId, message);
    validatePeriod(periodInMilliSeconds);
    return pushReactivePeriodicMessageWithMessageId(
        queueName, messageId, message, periodInMilliSeconds);
  }
}
