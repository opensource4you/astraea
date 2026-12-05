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

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.astraea.common.Utils;
import org.astraea.common.admin.Admin;
import org.astraea.common.admin.Partition;
import org.astraea.common.admin.TopicPartition;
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
  void testPushCsvToMultipleTopics() {
    var topics = Set.of(Utils.randomString(), Utils.randomString());
    try (var admin = Admin.of(SERVICE.bootstrapServers())) {
      for (var topic : topics) {
        admin.creator().topic(topic).numberOfPartitions(1).run().toCompletableFuture().join();
      }
      var status =
          DataNode.pushCsv(
              SERVICE.bootstrapServers(), List.of(Map.of("name", "test")), topics, true);
      Assertions.assertEquals("succeed to push 2", status);

      var partitions = admin.topicPartitions(topics).toCompletableFuture().join();
      var received =
          admin.latestRecords(partitions, 1, Duration.ofSeconds(10)).toCompletableFuture().join();
      for (var topic : topics) {
        var records = received.get(TopicPartition.of(topic, 0));
        Assertions.assertNotNull(records, topic);
        Assertions.assertEquals(1, records.size());
        Assertions.assertEquals(
            "{\"name\":\"test\"}", new String(records.get(0).key(), StandardCharsets.UTF_8));
      }
    }
  }

  @Test
  void testPushCsvPartialFailure() {
    var topic = Utils.randomString();
    try (var admin = Admin.of(SERVICE.bootstrapServers())) {
      admin.creator().topic(topic).numberOfPartitions(1).run().toCompletableFuture().join();
      // The first record exceeds the producer's default max.request.size of 1 MiB.
      var rows =
          List.<Map<String, Object>>of(
              Map.of("key", "x".repeat(2 * 1024 * 1024)), Map.of("key", "ok"));
      var failure =
          Assertions.assertThrows(
              IllegalStateException.class,
              () -> DataNode.pushCsv(SERVICE.bootstrapServers(), rows, Set.of(topic), false));
      Assertions.assertTrue(
          failure.getMessage().contains("1 succeeded, 1 failed"), failure::getMessage);
      Assertions.assertTrue(
          failure.getMessage().contains("selected row 1 for topic " + topic), failure::getMessage);
      Assertions.assertInstanceOf(RecordTooLargeException.class, failure.getCause());

      var partition = TopicPartition.of(topic, 0);
      Assertions.assertEquals(
          Map.of(partition, 1L),
          admin.latestOffsets(Set.of(partition)).toCompletableFuture().join());
    }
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
}
