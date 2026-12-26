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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.github.sonus21.rqueue.CoreUnitTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

@CoreUnitTest
class PartitionUtilsTest {
  // Kafka 4.1 BuiltInPartitioner.partitionForKey, covering all four tail lengths,
  // negative hashes, non-power-of-two counts and multibyte UTF-8 keys.
  @ParameterizedTest
  @CsvSource({
    "A,4,2",
    "ab,13,10",
    "abc,13,12",
    "abcd,13,11",
    "tenant-a,7,0",
    "account-21,7,1",
    "tenant-東京,13,9",
    "用户1,13,3",
    "tenant-b,1,0"
  })
  void matchesKafka(String key, int count, int expected) {
    assertEquals(expected, PartitionUtils.partitionIndex(key, count));
  }

  @Test
  void signedHashCanBeReusedWithADifferentPartitionCount() {
    int hash = PartitionUtils.partitionHash("tenant-a");
    assertEquals(-502566269, hash);
    assertEquals(3, PartitionUtils.partitionIndex(hash, 4));
    assertEquals(0, PartitionUtils.partitionIndex(hash, 7));
  }

  @Test
  void requiresPositivePartitionCount() {
    assertThrows(IllegalArgumentException.class, () -> PartitionUtils.partitionIndex("A", 0));
    assertThrows(IllegalArgumentException.class, () -> PartitionUtils.partitionIndex("A", -1));
  }
}
