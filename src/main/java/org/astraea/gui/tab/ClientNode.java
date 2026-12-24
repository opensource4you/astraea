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
import java.util.function.Function;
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

  /**
   * @return the lag of partition, or empty if the group has no progress on the partition. The
   *     unknown lag must not be counted, since it is not equal to "consume nothing".
   */
  private static Optional<Long> lag(
      Map<TopicPartition, Long> progress,
      Map<TopicPartition, Partition> partitions,
      TopicPartition tp) {
    return Optional.ofNullable(progress.get(tp))
        .flatMap(
            offset ->
                Optional.ofNullable(partitions.get(tp))
                    .map(p -> Math.max(0, p.latestOffset() - offset)));
  }

  private static Optional<Long> totalLag(
      Map<TopicPartition, Long> progress, Map<TopicPartition, Partition> partitions) {
    var lags =
        progress.keySet().stream().flatMap(tp -> lag(progress, partitions, tp).stream()).toList();
    return lags.isEmpty()
        ? Optional.empty()
        : Optional.of(lags.stream().mapToLong(Long::longValue).sum());
  }

  private static Map<TopicPartition, Partition> index(List<Partition> partitions) {
    return partitions.stream()
        .collect(Collectors.toMap(Partition::topicPartition, p -> p, (l, r) -> l));
  }

  static List<Map<String, Object>> groupResult(
      List<ConsumerGroup> cgs, List<ShareGroup> sgs, List<Partition> partitions) {
    var pts = index(partitions);
    var result = new ArrayList<Map<String, Object>>();
    cgs.forEach(
        cg -> {
          var r = new LinkedHashMap<String, Object>();
          r.put(GROUP_NAME_KEY, cg.groupId());
          r.put("type", cg.type());
          r.put("state", cg.state());
          r.put("members", cg.assignment().size());
          totalLag(cg.consumeProgress(), pts).ifPresent(lag -> r.put("lag", lag));
          r.put("assignor", cg.assignor());
          r.put("coordinator", cg.coordinatorId());
          result.add(r);
        });
    sgs.forEach(
        sg -> {
          var r = new LinkedHashMap<String, Object>();
          r.put(GROUP_NAME_KEY, sg.groupId());
          r.put("type", GroupType.SHARE.name());
          r.put("state", sg.state());
          r.put("members", sg.assignment().size());
          totalLag(sg.consumeProgress(), pts).ifPresent(lag -> r.put("lag", lag));
          r.put("coordinator", sg.coordinatorId());
          result.add(r);
        });
    return result;
  }

  /**
   * @return the progress and the owner of each partition used by groups. The share groups are
   *     listed with the consumer groups, and they can be distinguished by "type".
   */
  static List<Map<String, Object>> consumerResult(
      List<ConsumerGroup> cgs, List<ShareGroup> sgs, List<Partition> partitions) {
    var pts = index(partitions);
    var consumers =
        cgs.stream()
            .flatMap(
                cg ->
                    Stream.concat(
                            cg.consumeProgress().keySet().stream(),
                            cg.assignment().values().stream().flatMap(Collection::stream))
                        .distinct()
                        .map(
                            tp -> {
                              var ms =
                                  cg.assignment().entrySet().stream()
                                      .filter(e -> e.getValue().contains(tp))
                                      .map(Map.Entry::getKey)
                                      .toList();
                              var result =
                                  row(cg.groupId(), cg.type(), tp, cg.consumeProgress(), pts);
                              result.put("client host", join(ms, ConsumerMember::host));
                              result.put("client id", join(ms, ConsumerMember::clientId));
                              result.put("member id", join(ms, ConsumerMember::memberId));
                              var instanceIds = join(ms, m -> m.groupInstanceId().orElse(""));
                              if (!instanceIds.isEmpty()) result.put("instance id", instanceIds);
                              return result;
                            }));
    var shares =
        sgs.stream()
            .flatMap(
                sg ->
                    Stream.concat(
                            sg.consumeProgress().keySet().stream(),
                            sg.assignment().values().stream().flatMap(Collection::stream))
                        .distinct()
                        .map(
                            tp -> {
                              var ms =
                                  sg.assignment().entrySet().stream()
                                      .filter(e -> e.getValue().contains(tp))
                                      .map(Map.Entry::getKey)
                                      .toList();
                              var result =
                                  row(
                                      sg.groupId(),
                                      GroupType.SHARE.name(),
                                      tp,
                                      sg.consumeProgress(),
                                      pts);
                              result.put("client host", join(ms, ShareMember::host));
                              result.put("client id", join(ms, ShareMember::clientId));
                              result.put("member id", join(ms, ShareMember::memberId));
                              return result;
                            }));
    return Stream.concat(consumers, shares).collect(Collectors.toList());
  }

  private static Map<String, Object> row(
      String group,
      String type,
      TopicPartition tp,
      Map<TopicPartition, Long> progress,
      Map<TopicPartition, Partition> partitions) {
    var result = new LinkedHashMap<String, Object>();
    result.put("group", group);
    result.put("type", type);
    result.put("topic", tp.topic());
    result.put("partition", tp.partition());
    Optional.ofNullable(progress.get(tp)).ifPresent(offset -> result.put("offset", offset));
    lag(progress, partitions, tp).ifPresent(lag -> result.put("lag", lag));
    return result;
  }

  private static <T> String join(List<T> members, Function<T, String> field) {
    return members.stream().map(field).filter(s -> !s.isEmpty()).collect(Collectors.joining(","));
  }

  private static Node groupNode(Context context) {

    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .quickFilters(MapUtils.of("has lag", "lag>0", "no members", "members==0"))
            .empty("No groups", "No consumer group or share group has joined this cluster yet.")
            .tableRefresher(
                (argument, logger) ->
                    FutureUtils.combine(
                        context
                            .admin()
                            .consumerGroupIds()
                            .thenCompose(context.admin()::consumerGroups),
                        context.admin().shareGroupIds().thenCompose(context.admin()::shareGroups),
                        context
                            .admin()
                            .topicNames(true)
                            .thenCompose(names -> context.admin().partitions(names)),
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
            .quickFilters(MapUtils.of("has lag", "lag>0"))
            .empty("No consumers", "No group is consuming any partition of this cluster.")
            .tableRefresher(
                (argument, logger) ->
                    FutureUtils.combine(
                        context
                            .admin()
                            .consumerGroupIds()
                            .thenCompose(context.admin()::consumerGroups),
                        context.admin().shareGroupIds().thenCompose(context.admin()::shareGroups),
                        context
                            .admin()
                            .topicNames(true)
                            .thenCompose(names -> context.admin().partitions(names)),
                        ClientNode::consumerResult))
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
            .empty("No transactions", "No transactional producer is using this cluster.")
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
            .empty(
                "No producers",
                "No producer has written to this cluster recently. The idle producers are"
                    + " forgotten by brokers.")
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
                "groups", groupNode(context),
                "consumers", consumerNode(context),
                "producers", producerNode(context),
                "transactions", transactionNode(context)))
        .node();
  }
}
