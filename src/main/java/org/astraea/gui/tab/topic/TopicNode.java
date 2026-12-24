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
package org.astraea.gui.tab.topic;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;
import javafx.geometry.Side;
import javafx.scene.Node;
import org.astraea.common.DataSize;
import org.astraea.common.FutureUtils;
import org.astraea.common.MapUtils;
import org.astraea.common.admin.Broker;
import org.astraea.common.admin.Partition;
import org.astraea.common.admin.ProducerState;
import org.astraea.common.admin.TopicConfigs;
import org.astraea.common.admin.TopicPartitionPath;
import org.astraea.common.metrics.broker.HasRate;
import org.astraea.common.metrics.broker.ServerMetrics;
import org.astraea.gui.Context;
import org.astraea.gui.Ui;
import org.astraea.gui.button.SelectBox;
import org.astraea.gui.pane.FirstPart;
import org.astraea.gui.pane.PaneBuilder;
import org.astraea.gui.pane.SecondPart;
import org.astraea.gui.pane.Slide;
import org.astraea.gui.text.EditableText;
import org.astraea.gui.text.TextInput;

public class TopicNode {

  private static final String TOPIC_NAME_KEY = "topic";
  private static final String INTERNAL_KEY = "internal";

  private static Node metricsNode(Context context) {
    var selectBox =
        SelectBox.single(
            Arrays.stream(ServerMetrics.Topic.values())
                .map(ServerMetrics.Topic::toString)
                .collect(Collectors.toList()),
            ServerMetrics.Topic.values().length);
    var firstPart =
        FirstPart.builder()
            .selectBox(selectBox)
            .clickName("REFRESH")
            .empty(
                "No metrics",
                "Set the broker JMX port on the connection page. The metrics are read from the JMX"
                    + " of brokers.")
            .tableRefresher(
                (argument, logger) ->
                    CompletableFuture.supplyAsync(
                        () -> {
                          var metric =
                              argument.selectedKeys().stream()
                                  .flatMap(
                                      name ->
                                          Arrays.stream(ServerMetrics.Topic.values())
                                              .filter(c -> c.alias().equals(name)))
                                  .findFirst()
                                  .orElse(ServerMetrics.Topic.BYTES_IN_PER_SEC);

                          var nodeMeters =
                              context.brokerClients().entrySet().stream()
                                  .collect(
                                      MapUtils.toSortedMap(
                                          Map.Entry::getKey,
                                          entry -> metric.fetch(entry.getValue())));
                          var topics =
                              nodeMeters.values().stream()
                                  .flatMap(Collection::stream)
                                  .map(ServerMetrics.Topic.Meter::topic)
                                  .collect(Collectors.toSet());

                          return topics.stream()
                              .map(
                                  topic -> {
                                    var map = new LinkedHashMap<String, Object>();
                                    map.put(TOPIC_NAME_KEY, topic);
                                    nodeMeters.forEach(
                                        (nodeId, meters) -> {
                                          var key = String.valueOf(nodeId);
                                          var value =
                                              meters.stream()
                                                  .filter(m -> m.topic().equals(topic))
                                                  .mapToDouble(HasRate::fiveMinuteRate)
                                                  .sum();
                                          switch (metric) {
                                            case BYTES_IN_PER_SEC, BYTES_OUT_PER_SEC ->
                                                map.put(key, DataSize.Byte.of((long) value));
                                            default -> map.put(key, value);
                                          }
                                        });
                                    return map;
                                  })
                              .collect(Collectors.toList());
                        }))
            .build();

    return PaneBuilder.of().firstPart(firstPart).build();
  }

  private static Node configNode(Context context) {
    var selectBox = SelectBox.single(List.of("use broker", "use controller"), 2);
    var firstPart =
        FirstPart.builder()
            .selectBox(selectBox)
            .clickName("REFRESH")
            .quickFilters(MapUtils.of("hide internal", INTERNAL_KEY + "=false"))
            .empty("No topics", "This cluster has no topic yet. Use the create tab to add one.")
            .tableRefresher(
                (argument, logger) ->
                    FutureUtils.combine(
                        context
                            .admin()
                            .topicNames(true)
                            .thenCompose(
                                names ->
                                    context
                                        .admin()
                                        .topics(
                                            names,
                                            argument.selectedKeys().contains("use controller"))
                                        .thenApply(
                                            topics ->
                                                topics.stream()
                                                    .map(
                                                        t -> Map.entry(t.name(), t.config().raw())))
                                        .exceptionally(
                                            e -> {
                                              // previous kafka does not check topic config. The
                                              // configs
                                              // APIs return error if there are corrupted configs
                                              logger.log(e.getMessage());
                                              return names.stream()
                                                  .map(n -> Map.entry(n, Map.of()));
                                            })),
                        context.admin().internalTopicNames(),
                        (topics, internalNames) ->
                            topics
                                .map(
                                    e -> {
                                      var map = new LinkedHashMap<String, Object>();
                                      map.put(TOPIC_NAME_KEY, e.getKey());
                                      map.put(INTERNAL_KEY, internalNames.contains(e.getKey()));
                                      map.putAll(new TreeMap<>(e.getValue()));
                                      return map;
                                    })
                                .collect(Collectors.toList())))
            .build();
    var secondPart =
        SecondPart.builder()
            .editableKeys(TopicConfigs.ALL_CONFIGS)
            .buttonName("ALTER")
            .action(
                (tables, input, logger) -> {
                  var topicsToAlter =
                      tables.stream()
                          .flatMap(
                              m ->
                                  Optional.ofNullable(m.get(TOPIC_NAME_KEY))
                                      .map(Object::toString)
                                      .stream())
                          .collect(Collectors.toSet());
                  if (topicsToAlter.isEmpty()) {
                    logger.log("nothing to alter");
                    return CompletableFuture.completedStage(null);
                  }
                  return context
                      .admin()
                      .internalTopicNames()
                      .thenCompose(
                          internalTopics -> {
                            var unset =
                                topicsToAlter.stream()
                                    .collect(
                                        Collectors.toMap(
                                            Function.identity(), b -> input.emptyValueKeys()));
                            var set =
                                topicsToAlter.stream()
                                    .collect(
                                        Collectors.toMap(
                                            Function.identity(), b -> input.nonEmptyTexts()));
                            if (unset.isEmpty() && set.isEmpty()) {
                              logger.log("nothing to alter");
                              return CompletableFuture.completedStage(null);
                            }
                            return context
                                .admin()
                                .unsetTopicConfigs(unset)
                                .thenCompose(ignored -> context.admin().setTopicConfigs(set))
                                .thenAccept(
                                    ignored -> logger.log("succeed to alter: " + topicsToAlter));
                          });
                })
            .build();
    return PaneBuilder.of().firstPart(firstPart).secondPart(secondPart).build();
  }

  private static Node basicNode(Context context) {
    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .quickFilters(MapUtils.of("hide internal", INTERNAL_KEY + "=false"))
            .empty("No topics", "This cluster has no topic yet. Use the create tab to add one.")
            .tableRefresher(
                (argument, logger) ->
                    context
                        .admin()
                        .topicNames(true)
                        .thenCompose(
                            topics ->
                                FutureUtils.combine(
                                    context.admin().brokers(),
                                    context.admin().partitions(topics),
                                    context
                                        .admin()
                                        .topicPartitions(topics)
                                        .thenCompose(tps -> context.admin().producerStates(tps)),
                                    TopicNode::basicResult)))
            .build();

    var secondPart =
        SecondPart.builder()
            .buttonName("DELETE")
            .action(
                (items, inputs, logger) -> {
                  var topicsToDelete =
                      items.stream()
                          .flatMap(
                              map ->
                                  Optional.ofNullable(map.get(TOPIC_NAME_KEY))
                                      .map(Object::toString)
                                      .stream())
                          .collect(Collectors.toSet());
                  if (topicsToDelete.isEmpty()) {
                    logger.log("nothing to delete");
                    return CompletableFuture.completedStage(null);
                  }
                  return context
                      .admin()
                      .internalTopicNames()
                      .thenCompose(
                          internalTopics -> {
                            var internal =
                                topicsToDelete.stream()
                                    .filter(internalTopics::contains)
                                    .collect(Collectors.toSet());
                            if (!internal.isEmpty())
                              throw new IllegalArgumentException(
                                  "internal topics: " + internal + " can't be deleted");
                            return context.admin().deleteTopics(topicsToDelete);
                          })
                      .thenAccept(
                          ignored -> logger.log("succeed to delete topics: " + topicsToDelete));
                })
            .build();
    return PaneBuilder.of().firstPart(firstPart).secondPart(secondPart).build();
  }

  public static Node createNode(Context context) {
    var numberOfPartitionsKey = "number of partitions";
    var numberOfReplicasKey = "number of replicas";

    var multiInput =
        List.of(
            TextInput.required(
                TOPIC_NAME_KEY,
                EditableText.singleLine()
                    .hint("letters, digits, dot, underscore and hyphen")
                    .validator(TopicNode::checkName)
                    .disallowEmpty()
                    .build()),
            TextInput.of(
                numberOfPartitionsKey,
                EditableText.singleLine().onlyNumber().hint("1 if empty").build()),
            TextInput.of(
                numberOfReplicasKey,
                EditableText.singleLine()
                    .onlyNumber()
                    .hint("1 if empty. It can't exceed the number of brokers")
                    .build()),
            TextInput.of(
                TopicConfigs.CLEANUP_POLICY_CONFIG,
                TopicConfigs.ALL_CONFIGS,
                EditableText.singleLine().hint("optional config. like delete or compact").build()),
            TextInput.of(
                TopicConfigs.COMPRESSION_TYPE_CONFIG,
                TopicConfigs.ALL_CONFIGS,
                EditableText.singleLine().hint("optional config. like producer or zstd").build()),
            TextInput.of(
                TopicConfigs.MESSAGE_TIMESTAMP_TYPE_CONFIG,
                TopicConfigs.ALL_CONFIGS,
                EditableText.singleLine()
                    .hint("optional config. like CreateTime or LogAppendTime")
                    .build()));

    var firstPart =
        FirstPart.builder()
            .description(
                "Create a topic. The first three rows are the name and the size of topic, and the"
                    + " other rows are optional configs. Choose the name of config from the list,"
                    + " and type its value.")
            .textInputs(multiInput)
            .clickName("CREATE")
            .tableRefresher(
                (argument, logger) -> {
                  var allConfigs = new HashMap<>(argument.nonEmptyTexts());
                  var name = allConfigs.remove(TOPIC_NAME_KEY);
                  var partitions =
                      Optional.ofNullable(allConfigs.remove(numberOfPartitionsKey))
                          .map(Integer::parseInt)
                          .orElse(1);
                  var replicas =
                      Optional.ofNullable(allConfigs.remove(numberOfReplicasKey))
                          .map(Short::parseShort)
                          .orElse((short) 1);
                  if (partitions < 1 || replicas < 1)
                    throw new IllegalArgumentException(
                        "the number of partitions and replicas must be bigger than zero");
                  return FutureUtils.combine(
                          context.admin().topicNames(true),
                          context.admin().brokers(),
                          (names, brokers) -> {
                            if (names.contains(name))
                              throw new IllegalArgumentException(
                                  "the topic \"" + name + "\" already exists");
                            // the cluster rejects it anyway, but the reason is hard to read
                            if (replicas > brokers.size())
                              throw new IllegalArgumentException(
                                  "the number of replicas ("
                                      + replicas
                                      + ") exceeds the number of brokers ("
                                      + brokers.size()
                                      + ")");
                            return name;
                          })
                      .thenCompose(
                          ignored ->
                              context
                                  .admin()
                                  .creator()
                                  .topic(name)
                                  .numberOfPartitions(partitions)
                                  .numberOfReplicas(replicas)
                                  .configs(allConfigs)
                                  .run()
                                  .thenApply(
                                      i -> {
                                        logger.log("succeed to create the topic \"" + name + "\"");
                                        // show the new topic
                                        Ui.navigator().open("topic", "topics", "topic=" + name);
                                        return List.<Map<String, Object>>of();
                                      }));
                })
            .build();

    return PaneBuilder.of().firstPart(firstPart).build();
  }

  /**
   * @return the reason why the name is illegal, or null if it is legal
   */
  static String checkName(String name) {
    if (name.equals(".") || name.equals("..")) return "the name can't be \".\" or \"..\"";
    if (name.length() > 249) return "the name can't be longer than 249 characters";
    if (!name.matches("[a-zA-Z0-9._-]+"))
      return "only letters, digits, dot, underscore and hyphen are allowed";
    return null;
  }

  private static List<Map<String, Object>> basicResult(
      List<Broker> brokers, List<Partition> partitions, List<ProducerState> producerStates) {
    var topicSize =
        brokers.stream()
            .flatMap(n -> n.topicPartitionPaths().stream())
            .collect(
                Collectors.groupingBy(
                    TopicPartitionPath::topic,
                    Collectors.mapping(
                        TopicPartitionPath::size, Collectors.reducing(0L, Long::sum))));

    var topicPartitions = partitions.stream().collect(Collectors.groupingBy(Partition::topic));
    var topicProducers =
        producerStates.stream()
            .collect(
                Collectors.groupingBy(
                    ProducerState::topic,
                    Collectors.mapping(ProducerState::producerId, Collectors.toSet())));
    return topicPartitions.keySet().stream()
        .sorted()
        .map(
            topic -> {
              var ps = topicPartitions.getOrDefault(topic, List.of());
              var result = new LinkedHashMap<String, Object>();
              result.put(TOPIC_NAME_KEY, topic);
              ps.stream().findFirst().ifPresent(p -> result.put(INTERNAL_KEY, p.internal()));
              result.put("number of partitions", ps.size());
              result.put(
                  "number of replicas", ps.stream().mapToInt(p -> p.replicas().size()).sum());
              result.put("size", DataSize.Byte.of(topicSize.getOrDefault(topic, 0L)));
              ps.stream().flatMap(p -> p.maxTimestamp().stream()).mapToLong(t -> t).max().stream()
                  .mapToObj(
                      t -> LocalDateTime.ofInstant(Instant.ofEpochMilli(t), ZoneId.systemDefault()))
                  .findFirst()
                  .ifPresent(t -> result.put("max timestamp", t));
              // producer states is supported by kafka 2.8.0+
              if (!topicProducers.isEmpty())
                result.put(
                    "number of producer id", topicProducers.getOrDefault(topic, Set.of()).size());
              ps.stream()
                  .flatMap(p -> p.replicas().stream())
                  .collect(Collectors.groupingBy(Broker::id))
                  .entrySet()
                  .stream()
                  .sorted(Map.Entry.comparingByKey())
                  .forEach(
                      entry -> result.put("broker:" + entry.getKey(), entry.getValue().size()));
              return result;
            })
        .collect(Collectors.toList());
  }

  public static Node of(Context context) {
    return Slide.of(
            Side.TOP,
            MapUtils.of(
                "topics", basicNode(context),
                "partitions", PartitionNode.of(context),
                "replicas", ReplicaNode.of(context),
                "configs", configNode(context),
                "metrics", metricsNode(context),
                "create", createNode(context)))
        .node();
  }
}
