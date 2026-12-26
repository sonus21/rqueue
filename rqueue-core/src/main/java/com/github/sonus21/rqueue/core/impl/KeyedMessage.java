/*
 * Copyright (c) 2026 Sonu Kumar
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.sonus21.rqueue.core.impl;

import com.github.sonus21.rqueue.utils.PartitionUtils;

/** Discard the producer key before building the message envelope. */
record KeyedMessage(int partitionHash, Object payload) {
  KeyedMessage(String key, Object payload) {
    this(PartitionUtils.partitionHash(key), payload);
  }

  KeyedMessage {
    if (payload == null) {
      throw new IllegalArgumentException("message must not be null");
    }
  }
}
