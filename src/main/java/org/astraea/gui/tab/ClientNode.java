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

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javafx.geometry.Side;
import javafx.scene.Node;
import org.astraea.common.FutureUtils;
import org.astraea.common.MapUtils;
import org.astraea.common.admin.ConsumerGroup;
import org.astraea.common.admin.ConsumerMember;
import org.astraea.common.admin.GroupType;
import org.astraea.common.admin.Partition;
import org.astraea.common.admin.ProducerState;
import org.astraea.common.admin.ShareGroup;
import org.astraea.common.admin.ShareMember;
import org.astraea.common.admin.TopicPartition;
import org.astraea.common.admin.Transaction;
import org.astraea.gui.Context;
import org.astraea.gui.pane.FirstPart;
import org.astraea.gui.pane.PaneBuilder;
import org.astraea.gui.pane.SecondPart;
import org.astraea.gui.pane.Slide;

public class ClientNode {

  private static final String LINE_LIMIT_KEY = "lines";
  private static final String GROUP_NAME_KEY = "group";

  static List<Map<String, Object>> groupResult(List<ConsumerGroup> cgs, List<ShareGroup> sgs) {
    var result = new ArrayList<Map<String, Object>>();
    cgs.forEach(
        cg -> {
          var r = new LinkedHashMap<String, Object>();
          r.put(GROUP_NAME_KEY, cg.groupId());
          r.put("type", cg.type());
          r.put("assignor", cg.assignor());
          r.put("state", cg.state());
          r.put("coordinator", cg.coordinatorId());
          r.put(
              "members",
              cg.assignment().keySet().stream()
                  .map(ConsumerMember::memberId)
                  .collect(Collectors.joining(",")));
          result.add(r);
        });
    sgs.forEach(
        sg -> {
          var r = new LinkedHashMap<String, Object>();
          r.put(GROUP_NAME_KEY, sg.groupId());
          r.put("type", GroupType.SHARE.name());
          r.put("state", sg.state());
          r.put("coordinator", sg.coordinatorId());
          r.put(
              "members",
              sg.assignment().keySet().stream()
                  .map(ShareMember::memberId)
                  .collect(Collectors.joining(",")));
          result.add(r);
        });
    return result;
  }

  static List<Map<String, Object>> shareResult(List<ShareGroup> cgs, List<Partition> partitions) {
    var pts = partitions.stream().collect(Collectors.groupingBy(Partition::topicPartition));
    return cgs.stream()
        .flatMap(
            cg ->
                cg.assignment().values().stream()
                    .flatMap(Collection::stream)
                    .distinct()
                    .map(
                        tp -> {
                          var result = new LinkedHashMap<String, Object>();
                          result.put("group", cg.groupId());
                          result.put("topic", tp.topic());
                          result.put("partition", tp.partition());
                          Optional.ofNullable(cg.consumeProgress().get(tp))
                              .ifPresent(offset -> result.put("offset", offset));
                          result.put(
                              "lag",
                              pts.get(tp).get(0).latestOffset()
                                  - Optional.ofNullable(cg.consumeProgress().get(tp)).orElse(0L));
                          var ms =
                              cg.assignment().entrySet().stream()
                                  .filter(e -> e.getValue().contains(tp))
                                  .map(Map.Entry::getKey)
                                  .toList();
                          result.put(
                              "client host",
                              ms.stream().map(ShareMember::host).collect(Collectors.joining(",")));
                          result.put(
                              "client id",
                              ms.stream()
                                  .map(ShareMember::clientId)
                                  .collect(Collectors.joining(",")));
                          result.put(
                              "member id",
                              ms.stream()
                                  .map(ShareMember::memberId)
                                  .collect(Collectors.joining(",")));
                          return result;
                        }))
        .collect(Collectors.toList());
  }

  static List<Map<String, Object>> consumerResult(
      List<ConsumerGroup> cgs, List<Partition> partitions) {
    var pts = partitions.stream().collect(Collectors.groupingBy(Partition::topicPartition));
    return cgs.stream()
        .flatMap(
            cg ->
                Stream.concat(
                        cg.consumeProgress().keySet().stream(),
                        cg.assignment().values().stream().flatMap(Collection::stream))
                    .distinct()
                    .map(
                        tp -> {
                          var result = new LinkedHashMap<String, Object>();
                          result.put("group", cg.groupId());
                          result.put("type", cg.type());
                          result.put("topic", tp.topic());
                          result.put("partition", tp.partition());
                          Optional.ofNullable(cg.consumeProgress().get(tp))
                              .ifPresent(offset -> result.put("offset", offset));
                          result.put(
                              "lag",
                              pts.get(tp).get(0).latestOffset()
                                  - Optional.ofNullable(cg.consumeProgress().get(tp)).orElse(0L));
                          cg.assignment().entrySet().stream()
                              .filter(e -> e.getValue().contains(tp))
                              .map(Map.Entry::getKey)
                              .forEach(
                                  consumerMember -> {
                                    result.put("client host", consumerMember.host());
                                    result.put("client id", consumerMember.clientId());
                                    result.put("member id", consumerMember.memberId());
                                    consumerMember
                                        .groupInstanceId()
                                        .ifPresent(
                                            instanceId -> result.put("instance id", instanceId));
                                  });
                          return result;
                        }))
        .collect(Collectors.toList());
  }

  private static Node groupNode(Context context) {

    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .tableRefresher(
                (argument, logger) ->
                    FutureUtils.combine(
                        context
                            .admin()
                            .consumerGroupIds()
                            .thenCompose(context.admin()::consumerGroups),
                        context.admin().shareGroupIds().thenCompose(context.admin()::shareGroups),
                        ClientNode::groupResult))
            .build();
    var secondPart =
        SecondPart.builder()
            .buttonName("DELETE")
            .action(
                (items, inputs, logger) -> {
                  var groupsToDelete =
                      items.stream()
                          .flatMap(
                              map ->
                                  Optional.ofNullable(map.get(GROUP_NAME_KEY))
                                      .map(Object::toString)
                                      .stream())
                          .collect(Collectors.toSet());
                  if (groupsToDelete.isEmpty()) {
                    logger.log("nothing to delete");
                    return CompletableFuture.completedStage(null);
                  }
                  return context
                      .admin()
                      .deleteGroups(groupsToDelete)
                      .thenAccept(
                          ignored -> logger.log("succeed to delete groups: " + groupsToDelete));
                })
            .build();
    return PaneBuilder.of().firstPart(firstPart).secondPart(secondPart).build();
  }

  private static Node consumerNode(Context context) {
    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .tableRefresher(
                (argument, logger) ->
                    FutureUtils.combine(
                        context
                            .admin()
                            .consumerGroupIds()
                            .thenCompose(context.admin()::consumerGroups),
                        context
                            .admin()
                            .topicNames(true)
                            .thenCompose(names -> context.admin().partitions(names)),
                        ClientNode::consumerResult))
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }

  private static Node shareNode(Context context) {
    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .tableRefresher(
                (argument, logger) ->
                    FutureUtils.combine(
                        context.admin().shareGroupIds().thenCompose(context.admin()::shareGroups),
                        context
                            .admin()
                            .topicNames(true)
                            .thenCompose(names -> context.admin().partitions(names)),
                        ClientNode::shareResult))
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }

  private static List<Map<String, Object>> transactionResult(List<Transaction> transactions) {
    return transactions.stream()
        .map(
            transaction ->
                MapUtils.<String, Object>of(
                    "transaction id", transaction.transactionId(),
                    "coordinator id", transaction.coordinatorId(),
                    "state", transaction.state().alias(),
                    "producer id", transaction.producerId(),
                    "producer epoch", transaction.producerEpoch(),
                    "timeout", transaction.transactionTimeoutMs(),
                    "partitions",
                        transaction.topicPartitions().stream()
                            .map(TopicPartition::toString)
                            .collect(Collectors.joining(","))))
        .collect(Collectors.toUnmodifiableList());
  }

  public static Node transactionNode(Context context) {
    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .tableRefresher(
                (argument, logger) ->
                    context
                        .admin()
                        .transactionIds()
                        .thenCompose(context.admin()::transactions)
                        .thenApply(ClientNode::transactionResult))
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }

  private static List<Map<String, Object>> producerResult(Stream<ProducerState> states) {
    return states
        .map(
            state ->
                MapUtils.<String, Object>of(
                    "topic",
                    state.topic(),
                    "partition",
                    state.partition(),
                    "producer id",
                    state.producerId(),
                    "producer epoch",
                    state.producerEpoch(),
                    "last sequence",
                    state.lastSequence(),
                    "last timestamp",
                    LocalDateTime.ofInstant(
                        Instant.ofEpochMilli(state.lastTimestamp()), ZoneId.systemDefault())))
        .collect(Collectors.toList());
  }

  public static Node producerNode(Context context) {
    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .tableRefresher(
                (argument, logger) ->
                    context
                        .admin()
                        .topicNames(true)
                        .thenCompose(context.admin()::topicPartitions)
                        .thenCompose(context.admin()::producerStates)
                        .thenApply(
                            ps ->
                                ps.stream()
                                    .sorted(
                                        Comparator.comparing(ProducerState::topic)
                                            .thenComparing(ProducerState::partition)))
                        .thenApply(ClientNode::producerResult))
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }

  public static Node of(Context context) {
    return Slide.of(
            Side.TOP,
            MapUtils.of(
                "group", groupNode(context),
                "consumer", consumerNode(context),
                "share", shareNode(context),
                "producer", producerNode(context),
                "transaction", transactionNode(context)))
        .node();
  }
}
