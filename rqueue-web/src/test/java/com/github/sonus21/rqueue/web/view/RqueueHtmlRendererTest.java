/*
 * Copyright (c) 2026 Sonu Kumar
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * You may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.sonus21.rqueue.web.view;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.sonus21.rqueue.CoreUnitTest;
import com.github.sonus21.rqueue.models.db.QueueConfig;
import com.github.sonus21.rqueue.utils.TestUtils;
import java.util.Map;
import org.junit.jupiter.api.Test;

@CoreUnitTest
class RqueueHtmlRendererTest {

  @Test
  void queueDetailShowsPartitionCountOnlyForPartitionedQueues() {
    RqueueHtmlRenderer renderer = new RqueueHtmlRenderer();
    QueueConfig config = TestUtils.createQueueDetail("payments").toConfig();
    Map<String, Object> model = Map.of("queueName", config.getName(), "config", config);
    assertFalse(renderer.renderQueueDetail(model).contains("Partitions"));

    config.setPartitionCount(4);
    assertTrue(renderer
        .renderQueueDetail(model)
        .contains("Partitions</span><span class=\"qd-config-value\">4</span>"));
  }
}
