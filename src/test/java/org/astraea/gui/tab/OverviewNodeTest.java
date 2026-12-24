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

import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.astraea.common.admin.Broker;
import org.astraea.common.admin.Partition;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class OverviewNodeTest {

  private static Partition partition(String topic, int id, Integer leader, List<Broker> replicas) {
    return new Partition(
        topic, id, 0, 10, Optional.empty(), Optional.ofNullable(leader), replicas, replicas, false);
  }

  @Test
  void testSummary() {
    var brokers = List.of(Broker.of(0, "host0", 9092), Broker.of(1, "host1", 9092));
    var partitions =
        List.of(
            partition("a", 0, 0, brokers),
            partition("a", 1, 1, brokers),
            partition("__internal", 0, 1, List.of(brokers.get(1))));
    var summary =
        OverviewNode.summary(
            brokers, partitions, Set.of("__internal"), 3, List.of(), Optional.empty());
    Assertions.assertEquals(2, summary.brokers());
    Assertions.assertEquals(0, summary.offlineBrokers());
    Assertions.assertEquals(2, summary.topics());
    Assertions.assertEquals(1, summary.internalTopics());
    Assertions.assertEquals(3, summary.partitions());
    Assertions.assertEquals(5, summary.replicas());
    Assertions.assertEquals(3, summary.groups());
    Assertions.assertEquals(1, summary.loads().get(0).leaders());
    Assertions.assertEquals(2, summary.loads().get(1).leaders());
    Assertions.assertEquals(2, summary.loads().get(0).replicas());
    Assertions.assertEquals(3, summary.loads().get(1).replicas());
  }

  @Test
  void testOfflineBroker() {
    // the cluster lists only the live brokers, but the dead broker still owns the replicas
    var live = List.of(Broker.of(0, "host0", 9092));
    var replicas = List.of(live.get(0), Broker.of(2, "", -1));
    var summary =
        OverviewNode.summary(
            live,
            List.of(partition("a", 0, 0, replicas), partition("a", 1, null, replicas)),
            Set.of(),
            0,
            List.of(),
            Optional.empty());
    Assertions.assertEquals(2, summary.brokers());
    Assertions.assertEquals(1, summary.offlineBrokers());
    var dead = summary.loads().stream().filter(OverviewNode.Load::offline).toList();
    Assertions.assertEquals(1, dead.size());
    Assertions.assertEquals(2, dead.get(0).id());
    Assertions.assertEquals(2, dead.get(0).replicas());
    Assertions.assertEquals(0, dead.get(0).leaders());
  }
}
