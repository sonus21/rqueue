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

package com.github.sonus21.rqueue.utils;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import lombok.experimental.UtilityClass;

@UtilityClass
public class PartitionUtils {
  private static final int SEED = 0x9747b28c;
  private static final int MULTIPLIER = 0x5bd1e995;

  /** Matches Kafka's default keyed partitioner for a UTF-8 string key. */
  public static int partitionIndex(String key, int partitionCount) {
    return partitionIndex(partitionHash(key), partitionCount);
  }

  /** Keep all 32 bits so a redrive can route the message using the destination count. */
  public static int partitionHash(String key) {
    if (key == null || key.isBlank()) {
      throw new IllegalArgumentException("partitionKey must not be blank");
    }
    return murmur2(key.getBytes(StandardCharsets.UTF_8));
  }

  public static int partitionIndex(int hash, int partitionCount) {
    if (partitionCount <= 0) {
      throw new IllegalArgumentException("partitionCount must be a positive integer");
    }
    // Kafka clears the sign bit before taking the remainder.
    return (hash & Integer.MAX_VALUE) % partitionCount;
  }

  private static int murmur2(byte[] bytes) {
    ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
    int hash = SEED ^ bytes.length;
    while (buffer.remaining() >= Integer.BYTES) {
      int block = buffer.getInt() * MULTIPLIER;
      block ^= block >>> 24;
      hash = (hash * MULTIPLIER) ^ (block * MULTIPLIER);
    }
    if (buffer.hasRemaining()) {
      for (int shift = 0; buffer.hasRemaining(); shift += Byte.SIZE) {
        hash ^= Byte.toUnsignedInt(buffer.get()) << shift;
      }
      hash *= MULTIPLIER;
    }
    hash ^= hash >>> 13;
    hash *= MULTIPLIER;
    return hash ^ (hash >>> 15);
  }
}
