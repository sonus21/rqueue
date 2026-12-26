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

package com.github.sonus21.rqueue.listener;

import com.github.sonus21.rqueue.core.Job;
import com.github.sonus21.rqueue.core.RqueueMessage;
import com.github.sonus21.rqueue.models.db.Execution;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import lombok.experimental.UtilityClass;
import org.springframework.messaging.MessageHeaders;

/**
 *
 */
@UtilityClass
public class RqueueMessageHeaders {

  /**
   * This field is mapped to queue name, in the case of the Priority based queueing destination is
   * defined as
   *
   * <p>&lt;queue_name&gt;_&lt;priority&gt;
   */
  public static final String DESTINATION = "destination";

  /**
   * Id corresponding to this message
   */
  public static final String ID = "messageId";
  /**
   * this field will provide a {@link RqueueMessage} object
   */
  public static final String MESSAGE = "message";

  /**
   * A reference to {@link Job} object, that can be used in listener to perform different operation
   */
  public static final String JOB = "job";
  /**
   * A reference to {@link Execution} object, that can provide current execution detail A single job
   * can have more than one execution due to retry
   */
  public static final String EXECUTION = "execution";

  /**
   * NATS JetStream consumer name — set when a message was fetched for a specific named consumer so
   * that {@link RqueueMessageHandler} can route it to the correct {@code @RqueueListener} method.
   * Absent (null) for single-consumer queues and all Redis-backed queues.
   */
  public static final String CONSUMER_NAME = "consumerName";

  /** In-memory routing hint for the broker. Never serialized in the message body. */
  public static final String PARTITION_HASH = "partitionHash";

  private static final MessageHeaders emptyMessageHeaders =
      new MessageHeaders(Collections.emptyMap());

  public static MessageHeaders emptyMessageHeaders() {
    return emptyMessageHeaders;
  }

  public static MessageHeaders buildMessageHeaders(
      String destination,
      RqueueMessage rqueueMessage,
      Job job,
      Execution execution,
      MessageHeaders messageHeaders) {
    return buildMessageHeaders(destination, null, rqueueMessage, job, execution, messageHeaders);
  }

  public static MessageHeaders buildMessageHeaders(
      String destination,
      String consumerName,
      RqueueMessage rqueueMessage,
      Job job,
      Execution execution,
      MessageHeaders messageHeaders) {
    Map<String, Object> headers = new HashMap<>(10);
    headers.put(DESTINATION, destination);
    if (consumerName != null && !consumerName.isEmpty()) {
      headers.put(CONSUMER_NAME, consumerName);
    }
    headers.put(ID, rqueueMessage.getId());
    headers.put(MESSAGE, rqueueMessage);
    if (job != null) {
      headers.put(JOB, job);
    }
    if (execution != null) {
      headers.put(EXECUTION, execution);
    }
    if (messageHeaders != null && !messageHeaders.isEmpty()) {
      headers.putAll(messageHeaders);
    }
    return new MessageHeaders(headers);
  }
}
