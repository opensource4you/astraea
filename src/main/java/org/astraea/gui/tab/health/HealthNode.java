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
package org.astraea.gui.tab.health;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javafx.scene.Node;
import org.astraea.common.FutureUtils;
import org.astraea.common.admin.Admin;
import org.astraea.common.admin.Topic;
import org.astraea.common.admin.TopicChecker;
import org.astraea.common.admin.TopicConfigs;
import org.astraea.gui.Context;
import org.astraea.gui.Ui;
import org.astraea.gui.pane.FirstPart;
import org.astraea.gui.pane.PaneBuilder;

public class HealthNode {

  private static final String NO_LEADER = "no leader";
  private static final String NOT_WRITABLE = "not writable";
  private static final String UNDER_REPLICATED = "under replicated";
  private static final String EMPTY = "empty";
  private static final String NO_CONSUMER_GROUP = "no consumer group";
  private static final String NO_WRITE = "no write (1 hour)";
  private static final String UNBALANCED = "unbalanced";

  /** the max time to wait for the checks of topics */
  private static final Duration TOPIC_CHECK_TIMEOUT = Duration.ofSeconds(10);

  public static Node of(Context context) {
    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .tablesRefresher(
                (argument, logger) ->
                    FutureUtils.combine(
                        // the checks of topics read the offsets, and they get stuck when the
                        // partitions have no leader. The trouble of partitions must be shown
                        // anyway, so the slow checks are skipped.
                        badTopics(context.admin())
                            .toCompletableFuture()
                            .orTimeout(TOPIC_CHECK_TIMEOUT.toSeconds(), TimeUnit.SECONDS)
                            .handle(
                                (topics, error) -> {
                                  if (error == null) return Optional.of(topics);
                                  logger.log(
                                      "the checks of topics are skipped, since the cluster does"
                                          + " not answer in "
                                          + TOPIC_CHECK_TIMEOUT.toSeconds()
                                          + " seconds");
                                  return Optional.<List<Map<String, Object>>>empty();
                                }),
                        badPartitions(context.admin()),
                        (checkedTopics, partitions) -> {
                          var topics = checkedTopics.orElse(List.of());
                          var result = new LinkedHashMap<String, List<Map<String, Object>>>();
                          result.put(
                              "summary", summary(topics, partitions, checkedTopics.isPresent()));
                          result.put("partitions", partitions);
                          result.put("topics", topics);
                          // the sidebar shows the number of partitions having trouble
                          Ui.badge("health", partitions.size());
                          return result;
                        }))
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }

  /**
   * @return the number of issues of each check. The issues of partitions hurt the availability, so
   *     they are errors. By contrast, the issues of topics are only warnings.
   */
  static List<Map<String, Object>> summary(
      List<Map<String, Object>> topics, List<Map<String, Object>> partitions) {
    return summary(topics, partitions, true);
  }

  /**
   * @param topicsChecked false if the checks of topics are skipped
   */
  static List<Map<String, Object>> summary(
      List<Map<String, Object>> topics,
      List<Map<String, Object>> partitions,
      boolean topicsChecked) {
    return Stream.concat(
            Stream.of(NO_LEADER, NOT_WRITABLE, UNDER_REPLICATED)
                .map(key -> summary("partition", key, partitions, "error")),
            Stream.of(EMPTY, NO_CONSUMER_GROUP, NO_WRITE, UNBALANCED)
                .map(
                    key -> {
                      var row = summary("topic", key, topics, "warning");
                      if (!topicsChecked) {
                        row.put("count", "");
                        row.put("state", "skipped");
                      }
                      return row;
                    }))
        .collect(Collectors.toList());
  }

  private static Map<String, Object> summary(
      String target, String key, List<Map<String, Object>> rows, String level) {
    var count = rows.stream().filter(row -> Boolean.TRUE.equals(row.get(key))).count();
    var r = new LinkedHashMap<String, Object>();
    r.put("check", target + ": " + key);
    r.put("count", count);
    r.put("state", count == 0 ? "ok" : level);
    return r;
  }

  static CompletionStage<List<Map<String, Object>>> badTopics(Admin admin) {
    return FutureUtils.combine(
        admin.topicNames(List.of(TopicChecker.NO_DATA)),
        admin.topicNames(List.of(TopicChecker.NO_CONSUMER_GROUP)),
        admin.topicNames(
            List.of(TopicChecker.noWriteAfter(Duration.ofHours(1), Duration.ofSeconds(1)))),
        admin.topicNames(List.of(TopicChecker.skewPartition(0.5))),
        (noDataTopics, noConsumerTopics, noWriteTopics, skewTopics) ->
            Stream.of(
                    noDataTopics.stream(),
                    noConsumerTopics.stream(),
                    noWriteTopics.stream(),
                    skewTopics.stream())
                .flatMap(s -> s)
                .distinct()
                .map(
                    name -> {
                      var r = new LinkedHashMap<String, Object>();
                      r.put("topic", name);
                      r.put(EMPTY, noDataTopics.contains(name));
                      r.put(NO_CONSUMER_GROUP, noConsumerTopics.contains(name));
                      r.put(NO_WRITE, noWriteTopics.contains(name));
                      r.put(UNBALANCED, skewTopics.contains(name));
                      return r;
                    })
                .collect(Collectors.toList()));
  }

  /**
   * @return the partitions which have no leader, can't accept the write, or lose some in-sync
   *     replicas
   */
  public static CompletionStage<List<Map<String, Object>>> badPartitions(Admin admin) {
    return admin
        .topicNames(true)
        .thenCompose(
            names ->
                FutureUtils.combine(
                    admin.topics(names),
                    admin.partitions(names),
                    (topics, partitions) -> {
                      var minInSync =
                          topics.stream()
                              .collect(
                                  Collectors.toMap(
                                      Topic::name,
                                      t ->
                                          t.config()
                                              .value(TopicConfigs.MIN_IN_SYNC_REPLICAS_CONFIG)
                                              .map(Integer::parseInt)
                                              .orElse(1)));

                      return partitions.stream()
                          .filter(
                              p ->
                                  p.isr().size() < minInSync.getOrDefault(p.topic(), 1)
                                      || p.isr().size() < p.replicas().size()
                                      || p.leaderId().isEmpty())
                          .map(
                              p -> {
                                var r = new LinkedHashMap<String, Object>();
                                r.put("topic", p.topic());
                                r.put("partition", p.partition());
                                r.put("leader", p.leaderId().map(String::valueOf).orElse("null"));
                                r.put(
                                    "replicas",
                                    p.replicas().stream()
                                        .map(n -> String.valueOf(n.id()))
                                        .collect(Collectors.joining(",")));
                                r.put(
                                    "in-sync replicas",
                                    p.isr().stream()
                                        .map(n -> String.valueOf(n.id()))
                                        .collect(Collectors.joining(",")));
                                r.put(
                                    TopicConfigs.MIN_IN_SYNC_REPLICAS_CONFIG,
                                    minInSync.getOrDefault(p.topic(), 1));
                                r.put(NO_LEADER, p.leaderId().isEmpty());
                                r.put(
                                    NOT_WRITABLE,
                                    p.leaderId().isEmpty()
                                        || p.isr().size() < minInSync.getOrDefault(p.topic(), 1));
                                r.put(UNDER_REPLICATED, p.isr().size() < p.replicas().size());
                                return (Map<String, Object>) r;
                              })
                          .collect(Collectors.toList());
                    }));
  }
}
