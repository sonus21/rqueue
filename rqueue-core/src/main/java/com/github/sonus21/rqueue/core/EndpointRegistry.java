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

package com.github.sonus21.rqueue.core;

import com.github.sonus21.rqueue.exception.OverrideException;
import com.github.sonus21.rqueue.exception.QueueDoesNotExist;
import com.github.sonus21.rqueue.listener.QueueDetail;
import com.github.sonus21.rqueue.utils.PriorityUtils;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.experimental.UtilityClass;

/**
 * Stores all registered queue details
 *
 * <p>this stores all the queue details mapped from {@link
 * com.github.sonus21.rqueue.annotation.RqueueListener}.
 */
@UtilityClass
public class EndpointRegistry {

  private static final Object lock = new Object();
  // composite key: "queueName" for single-consumer, "queueName##consumerName" for multi-consumer
  private static final Map<String, QueueDetail> registry = new HashMap<>();
  // first registered QueueDetail per queue name — used by enqueue / management operations
  private static final Map<String, QueueDetail> primaryByName = new HashMap<>();

  private static String compositeKey(QueueDetail qd) {
    String cn = qd.getConsumerName();
    return (cn != null && !cn.isEmpty()) ? qd.getName() + "##" + cn : qd.getName();
  }

  /**
   * Get QueueDetail for the given queue. If queue is having priority than it should be called with
   * {@link com.github.sonus21.rqueue.utils.PriorityUtils#getQueueNameForPriority(String, String)}.
   *
   * @param queueName queue name
   * @return queue detail
   * @throws QueueDoesNotExist this error is thrown when queue is not registered.
   * @see #get(String, String)
   */
  public static QueueDetail get(String queueName) {
    QueueDetail queueDetail = primaryByName.get(queueName);
    if (queueDetail == null) {
      throw new QueueDoesNotExist(queueName);
    }
    return queueDetail;
  }

  /**
   * Get QueueDetail for the given queue, with priority
   *
   * @param queueName queue name
   * @param priority  priority of this queue like critical, high
   * @return queue detail
   * @throws QueueDoesNotExist this error is thrown when queue is not registered.
   */
  public static QueueDetail get(String queueName, String priority) {
    QueueDetail queueDetail =
        primaryByName.get(PriorityUtils.getQueueNameForPriority(queueName, priority));
    if (queueDetail == null) {
      throw new QueueDoesNotExist(queueName);
    }
    return queueDetail;
  }

  public static void register(QueueDetail queueDetail) {
    synchronized (lock) {
      String ck = compositeKey(queueDetail);
      QueueDetail existing = primaryByName.get(queueDetail.getName());
      if (existing != null && existing.getPartitionCount() != queueDetail.getPartitionCount()) {
        throw new IllegalArgumentException(
            "Conflicting partitionCount for queue " + queueDetail.getName() + ": registered "
                + existing.getPartitionCount() + ", requested " + queueDetail.getPartitionCount());
      }
      if (registry.containsKey(ck)) {
        throw new OverrideException(queueDetail.getName());
      }
      registry.put(ck, queueDetail);
      primaryByName.putIfAbsent(queueDetail.getName(), queueDetail);
      lock.notifyAll();
    }
  }

  public static void delete() {
    synchronized (lock) {
      registry.clear();
      primaryByName.clear();
      lock.notifyAll();
    }
  }

  public static List<String> getActiveQueues() {
    synchronized (lock) {
      List<String> queues = primaryByName.values().stream()
          .filter(QueueDetail::isActive)
          .map(QueueDetail::getName)
          .collect(Collectors.toList());
      lock.notifyAll();
      return queues;
    }
  }

  public static List<QueueDetail> getActiveQueueDetails() {
    synchronized (lock) {
      List<QueueDetail> queueDetails =
          registry.values().stream().filter(QueueDetail::isActive).collect(Collectors.toList());
      lock.notifyAll();
      return queueDetails;
    }
  }

  public static Map<String, QueueDetail> getActiveQueueMap() {
    synchronized (lock) {
      Map<String, QueueDetail> queueDetails = primaryByName.values().stream()
          .filter(QueueDetail::isActive)
          .collect(Collectors.toMap(QueueDetail::getName, Function.identity()));
      lock.notifyAll();
      return queueDetails;
    }
  }

  public static String toStr() {
    StringBuilder builder = new StringBuilder();
    synchronized (lock) {
      List<QueueDetail> queueDetails = new ArrayList<>(registry.values());
      queueDetails.sort(Comparator.comparing(QueueDetail::getName));
      for (QueueDetail q : queueDetails) {
        builder.append(q.toString());
        builder.append("\n");
      }
      lock.notifyAll();
    }
    return builder.toString();
  }

  public static int getActiveQueueCount() {
    return getActiveQueues().size();
  }

  public static int getRegisteredQueueCount() {
    return registry.size();
  }

  /**
   * Returns every {@link QueueDetail} registered under the given queue name, including all
   * {@code @RqueueListener} methods that share the same backing storage. Used by the
   * dashboard to render one subscriber row per handler. Returns an empty list when no
   * detail is registered.
   */
  public static List<QueueDetail> getAllForQueue(String queueName) {
    if (queueName == null) {
      return new ArrayList<>();
    }
    synchronized (lock) {
      List<QueueDetail> matches = registry.values().stream()
          .filter(qd -> queueName.equals(qd.getName()))
          .sorted(Comparator.comparing(qd -> {
            String cn = qd.getConsumerName();
            return cn == null ? "" : cn;
          }))
          .collect(Collectors.toList());
      lock.notifyAll();
      return matches;
    }
  }
}
