/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.astraea.gui.tab;

import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.astraea.common.Utils;
import org.astraea.common.admin.Admin;
import org.astraea.common.admin.Partition;
import org.astraea.it.Service;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class DataNodeTest {

  private static final Service SERVICE = Service.builder().numberOfBrokers(1).build();

  @AfterAll
  static void closeService() {
    SERVICE.close();
  }

  @Test
  void testBytes() {
    Assertions.assertEquals(1000L, DataNode.bytes("1KB"));
    Assertions.assertEquals(1000L * 1000 * 1000, DataNode.bytes(" 1GB "));
    Assertions.assertThrows(IllegalArgumentException.class, () -> DataNode.bytes("abc"));
    Assertions.assertThrows(IllegalArgumentException.class, () -> DataNode.bytes("1G"));
    Assertions.assertThrows(IllegalArgumentException.class, () -> DataNode.bytes("0MB"));
  }

  @Test
  void testGenerate() throws Exception {
    var topic = Utils.randomString();
    try (var admin = Admin.of(SERVICE.bootstrapServers())) {
      admin.creator().topic(topic).numberOfPartitions(3).run().toCompletableFuture().join();
      Utils.sleep(Duration.ofSeconds(2));
      // 2500 bytes with 1000 bytes per record -> 3 records, and the last one is smaller
      var result =
          DataNode.generate(
                  CompletableFuture.completedFuture(SERVICE.bootstrapServers()),
                  topic,
                  2500,
                  1000,
                  2,
                  ignored -> {})
              .get(30, TimeUnit.SECONDS);
      Assertions.assertEquals(1, result.size());
      Assertions.assertEquals(topic, result.get(0).get("topic"));
      Assertions.assertEquals(3L, result.get(0).get("records"));

      var partitions = admin.partitions(Set.of(topic)).toCompletableFuture().join();
      Assertions.assertEquals(
          3L, partitions.stream().mapToLong(Partition::latestOffset).sum(), "ps: " + partitions);
    }
  }

  @Test
  void testStopGenerate() throws Exception {
    var topic = Utils.randomString();
    try (var admin = Admin.of(SERVICE.bootstrapServers())) {
      admin.creator().topic(topic).numberOfPartitions(1).run().toCompletableFuture().join();
      Utils.sleep(Duration.ofSeconds(2));
      var expected = 100L * 1000 * 1000 * 1000;
      var future =
          DataNode.generate(
              CompletableFuture.completedFuture(SERVICE.bootstrapServers()),
              topic,
              expected,
              1000,
              0,
              ignored -> {});
      Utils.sleep(Duration.ofSeconds(2));
      Assertions.assertTrue(future.cancel(false));
      Assertions.assertThrows(CancellationException.class, future::join);
      // the writer must stop, so the offset stops growing after the buffered records are sent
      var stable = false;
      var previous = -1L;
      for (var i = 0; i < 20 && !stable; i++) {
        Utils.sleep(Duration.ofSeconds(3));
        var current =
            admin.partitions(Set.of(topic)).toCompletableFuture().join().get(0).latestOffset();
        stable = current == previous;
        previous = current;
      }
      Assertions.assertTrue(stable);
      Assertions.assertTrue(previous * 1000 < expected);
    }
  }

  @Test
  void testMatchedTopics() {
    var names = Set.of("orders", "payments", "payment-refunds", "a.b", "axb");
    Assertions.assertEquals(names, DataNode.matchedTopics(names, Optional.empty()));
    Assertions.assertEquals(names, DataNode.matchedTopics(names, Optional.of(" , ")));
    Assertions.assertEquals(Set.of("orders"), DataNode.matchedTopics(names, Optional.of("orders")));
    Assertions.assertEquals(
        Set.of("orders", "payments", "payment-refunds"),
        DataNode.matchedTopics(names, Optional.of("orders, payment*")));
    // the dot is a part of name rather than a wildcard
    Assertions.assertEquals(Set.of("a.b"), DataNode.matchedTopics(names, Optional.of("a.b")));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> DataNode.matchedTopics(names, Optional.of("nothing*")));
  }

  @Test
  void testCheckInputs() {
    Assertions.assertNull(DataNode.checkDuration("3s"));
    Assertions.assertNull(DataNode.checkDuration("500ms"));
    Assertions.assertNotNull(DataNode.checkDuration("soon"));
    Assertions.assertNull(DataNode.checkSize("500MB"));
    Assertions.assertNotNull(DataNode.checkSize("big"));
  }
}
