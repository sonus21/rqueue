/*
 * Copyright (c) 2026 Sonu Kumar
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.sonus21.rqueue.nats.internal;

import com.github.sonus21.rqueue.core.EndpointRegistry;
import com.github.sonus21.rqueue.core.RqueueMessage;
import com.github.sonus21.rqueue.enums.QueueType;
import com.github.sonus21.rqueue.exception.QueueDoesNotExist;
import com.github.sonus21.rqueue.listener.QueueDetail;
import com.github.sonus21.rqueue.listener.RqueueMessageHeaders;
import com.github.sonus21.rqueue.nats.RqueueNatsConfig;
import com.github.sonus21.rqueue.nats.RqueueNatsException;
import com.github.sonus21.rqueue.utils.PartitionUtils;
import io.nats.client.impl.Headers;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** One logical queue, with one exclusive subject filter per partition. Zero means unpartitioned. */
public record NatsPartitions(String base, int count) {
  public static final String HASH_HEADER = "X-RQ-Partition-Hash";

  public static NatsPartitions of(RqueueNatsConfig config, QueueDetail queue) {
    return new NatsPartitions(
        config.getSubjectPrefix() + queue.getName(), queue.getPartitionCount());
  }

  public static NatsPartitions destination(RqueueNatsConfig config, String name) {
    try {
      return of(config, EndpointRegistry.get(name));
    } catch (QueueDoesNotExist e) {
      // A dead-letter destination does not need a registered listener.
      return new NatsPartitions(config.getSubjectPrefix() + name, 0);
    }
  }

  public void ensureStream(
      NatsProvisioner provisioner,
      String stream,
      QueueType type,
      String description,
      boolean schedules) {
    if (enabled()) {
      provisioner.ensureStream(stream, List.of(base), type, description, schedules, this);
    } else if (schedules) {
      provisioner.ensureStream(stream, subjects(true), type, description, true);
    } else {
      provisioner.ensureStream(stream, List.of(base), type, description);
    }
  }

  public boolean enabled() {
    return count > 0;
  }

  public int consumerCount() {
    return Math.max(1, count);
  }

  public String subject(int partition) {
    return enabled() ? base + ".partition." + partition : base;
  }

  public static Headers publishHeaders(RqueueMessage message) {
    Headers headers = new Headers();
    if (message.getMessageHeaders() != null) {
      Integer hash =
          message.getMessageHeaders().get(RqueueMessageHeaders.PARTITION_HASH, Integer.class);
      if (hash != null) {
        headers.add(HASH_HEADER, hash.toString());
      }
    }
    return headers;
  }

  public String route(Headers headers) {
    if (!enabled()) {
      return base;
    }
    String hash = headers.getFirst(HASH_HEADER);
    if (hash == null) {
      throw new RqueueNatsException("Missing " + HASH_HEADER + " for " + base);
    }
    try {
      return subject(PartitionUtils.partitionIndex(Integer.parseInt(hash), count));
    } catch (NumberFormatException e) {
      throw new RqueueNatsException("Invalid " + HASH_HEADER + " for " + base, e);
    }
  }

  List<String> subjects(boolean schedules) {
    List<String> subjects = new ArrayList<>();
    for (int i = 0; i < consumerCount(); i++) {
      subjects.add(subject(i));
    }
    if (schedules) {
      subjects.add(base + ".sched.*");
    }
    return subjects;
  }

  void validateStream(String stream, Set<String> existing, boolean retentionMatches) {
    if (!enabled() && !existing.contains(base + ".partition.0")) {
      return;
    }
    Set<String> work = new HashSet<>(existing);
    work.remove(base + ".sched.*");
    if (!retentionMatches || !enabled() || !work.equals(new HashSet<>(subjects(false)))) {
      throw new RqueueNatsException(
          "Incompatible partition layout or retention for stream '" + stream
              + "'. Match the existing partition count and queue mode or migrate to a new stream.");
    }
  }

  public String durable(String group, int partition) {
    return enabled() ? group + "-partition-" + partition : group;
  }

  public void checkPriority(String priority) {
    if (enabled() && priority != null && !priority.isEmpty()) {
      throw new RqueueNatsException("Priority routing would break partition ordering on " + base);
    }
  }
}
