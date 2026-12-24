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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javafx.application.Platform;
import javafx.scene.Node;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonType;
import javafx.scene.control.CheckBox;
import javafx.scene.control.ComboBox;
import javafx.scene.control.Dialog;
import javafx.scene.control.Label;
import javafx.scene.layout.GridPane;
import javafx.scene.layout.Region;
import javafx.scene.layout.VBox;
import org.astraea.common.DataSize;
import org.astraea.common.MapUtils;
import org.astraea.common.admin.Broker;
import org.astraea.common.admin.ClusterInfo;
import org.astraea.common.admin.Replica;
import org.astraea.common.admin.TopicPartition;
import org.astraea.common.admin.TopicPartitionPath;
import org.astraea.common.admin.TopicPartitionReplica;
import org.astraea.common.function.Bi3Function;
import org.astraea.gui.Context;
import org.astraea.gui.Format;
import org.astraea.gui.Logger;
import org.astraea.gui.pane.Argument;
import org.astraea.gui.pane.Dialogs;
import org.astraea.gui.pane.FirstPart;
import org.astraea.gui.pane.PaneBuilder;
import org.astraea.gui.pane.SecondPart;

class ReplicaNode {

  static final String TOPIC_NAME_KEY = "topic";
  static final String PARTITION_KEY = "partition";
  static final String PATH_KEY = "path";
  static final String STATE_KEY = "state";
  static final String LEADER_SIZE_KEY = "leader size";
  static final String PROGRESS_KEY = "progress";

  static final String MOVE_BROKER_KEY = "move to brokers";

  static List<Map<String, Object>> allResult(ClusterInfo clusterInfo) {
    // There are two leader replicas if the leader replica is moving to another folder
    var leaderSizes = ClusterInfo.leaderSize(clusterInfo);
    return clusterInfo
        .replicaStream()
        .map(
            replica -> {
              var leaderSize = leaderSizes.getOrDefault(replica.topicPartition(), 0L);
              var result = new LinkedHashMap<String, Object>();
              result.put(TOPIC_NAME_KEY, replica.topic());
              result.put(PARTITION_KEY, replica.partition());
              result.put("broker", replica.brokerId());
              result.put(STATE_KEY, state(replica));
              // the broker hosting the offline replica can't tell the lag and the size
              if (!replica.isOffline()) {
                result.put("lag", replica.lag());
                result.put("size", DataSize.Byte.of(replica.size()));
              }
              if (!replica.isOffline() && leaderSize > replica.size()) {
                result.put(LEADER_SIZE_KEY, DataSize.Byte.of(leaderSize));
                result.put(
                    PROGRESS_KEY,
                    String.format(
                        "%.2f%%",
                        leaderSize == 0
                            ? 100D
                            : ((double) replica.size() / (double) leaderSize) * 100));
              }
              // the path is long, so it is the last column
              if (replica.path() != null) result.put(PATH_KEY, replica.path());
              return result;
            })
        .collect(Collectors.toList());
  }

  /**
   * @return the flags which are true. Showing each flag by a column makes the table too wide to
   *     read.
   */
  static String state(Replica replica) {
    var flags = new ArrayList<String>();
    if (replica.isLeader()) flags.add("leader");
    if (replica.isPreferredLeader()) flags.add("preferred");
    if (replica.isSync()) flags.add("in-sync");
    if (replica.isOffline()) flags.add("offline");
    if (replica.isFuture()) flags.add("future");
    if (replica.isAdding()) flags.add("adding");
    if (replica.isRemoving()) flags.add("removing");
    if (replica.isInternal()) flags.add("internal");
    return String.join(", ", flags);
  }

  static Bi3Function<List<Map<String, Object>>, Argument, Logger, CompletionStage<Void>>
      tableViewAction(Context context) {
    return (items, inputs, logger) -> {
      var partitions =
          items.stream()
              .flatMap(
                  item -> {
                    var topic = item.get(TOPIC_NAME_KEY);
                    var partition = item.get(PARTITION_KEY);
                    if (topic != null && partition != null)
                      return Stream.of(
                          TopicPartition.of(
                              topic.toString(), Integer.parseInt(partition.toString())));
                    return Stream.of();
                  })
              .collect(Collectors.toSet());
      if (partitions.isEmpty()) {
        logger.log("nothing to alter");
        return CompletableFuture.completedStage(null);
      }
      var moveTo =
          inputs
              .get(MOVE_BROKER_KEY)
              .map(
                  s ->
                      Arrays.stream(s.split(","))
                          .map(
                              idAndPath -> {
                                var ss = idAndPath.split(":");
                                if (ss.length == 1)
                                  return Map.entry(
                                      Integer.parseInt(ss[0]), Optional.<String>empty());
                                else return Map.entry(Integer.parseInt(ss[0]), Optional.of(ss[1]));
                              })
                          .collect(
                              MapUtils.toLinkedHashMap(Map.Entry::getKey, Map.Entry::getValue)));
      if (moveTo.isEmpty()) {
        logger.log("please define " + MOVE_BROKER_KEY);
        return CompletableFuture.completedStage(null);
      }

      var requestToMoveBrokers =
          partitions.stream()
              .collect(Collectors.toMap(tp -> tp, tp -> List.copyOf(moveTo.get().keySet())));

      var requestToMoveFolders =
          requestToMoveBrokers.entrySet().stream()
              .flatMap(
                  entry ->
                      entry.getValue().stream()
                          .flatMap(
                              id ->
                                  moveTo
                                      .get()
                                      .getOrDefault(id, Optional.empty())
                                      .map(
                                          path ->
                                              Map.entry(
                                                  TopicPartitionReplica.of(
                                                      entry.getKey().topic(),
                                                      entry.getKey().partition(),
                                                      id),
                                                  path))
                                      .stream()))
              .collect(MapUtils.toLinkedHashMap(Map.Entry::getKey, Map.Entry::getValue));

      return context
          .admin()
          .internalTopicNames()
          .thenCompose(
              internalTopics ->
                  context
                      .admin()
                      .moveToBrokers(
                          moveTo
                              .map(
                                  bkAndPaths ->
                                      partitions.stream()
                                          .collect(
                                              Collectors.toMap(
                                                  tp -> tp,
                                                  tp -> List.copyOf(bkAndPaths.keySet()))))
                              .orElse(Map.of()))
                      .thenCompose(
                          ignored ->
                              context
                                  .admin()
                                  .waitCluster(
                                      partitions.stream()
                                          .map(TopicPartition::topic)
                                          .collect(Collectors.toSet()),
                                      rs ->
                                          requestToMoveBrokers.entrySet().stream()
                                              .allMatch(
                                                  entry ->
                                                      rs.replicas(entry.getKey()).stream()
                                                          .map(Replica::brokerId)
                                                          .collect(Collectors.toSet())
                                                          .containsAll(entry.getValue())),
                                      Duration.ofSeconds(10),
                                      1))
                      .thenCompose(ignored -> context.admin().moveToFolders(requestToMoveFolders))
                      .thenAccept(
                          ignored -> logger.log("succeed to alter partitions: " + partitions)));
    };
  }

  private static Set<TopicPartition> partitions(List<Map<String, Object>> items) {
    return items.stream()
        .filter(item -> item.get(TOPIC_NAME_KEY) != null && item.get(PARTITION_KEY) != null)
        .map(
            item ->
                TopicPartition.of(
                    item.get(TOPIC_NAME_KEY).toString(),
                    Integer.parseInt(item.get(PARTITION_KEY).toString())))
        .collect(Collectors.toSet());
  }

  /**
   * @return the description of chosen brokers and folders. The format is "id:path,id". The order of
   *     brokers is the order chosen by users.
   */
  static String moveTo(List<Integer> brokers, Map<Integer, String> folders) {
    return brokers.stream()
        .map(id -> folders.containsKey(id) ? id + ":" + folders.get(id) : String.valueOf(id))
        .collect(Collectors.joining(","));
  }

  /**
   * show the dialog to choose the brokers and folders, so users don't need to type the ids and the
   * paths.
   *
   * @return the description of chosen brokers, or empty if users cancel it
   */
  private static CompletionStage<Optional<String>> chooseBrokers(
      int partitions, List<Broker> brokers) {
    var result = new CompletableFuture<Optional<String>>();
    Platform.runLater(
        () -> {
          try {
            var anyFolder = "any folder";
            // the order of checking brokers is the order of replicas
            var chosen = new ArrayList<Integer>();
            var folders = new LinkedHashMap<Integer, ComboBox<String>>();
            var preview = new Label();
            var dialog = new Dialog<String>();
            dialog.getDialogPane().getButtonTypes().addAll(ButtonType.OK, ButtonType.CANCEL);
            var ok = (Button) dialog.getDialogPane().lookupButton(ButtonType.OK);
            // moving replicas is heavy, so pressing ENTER must not run it
            ok.setDefaultButton(false);
            ok.setDisable(true);
            Runnable update =
                () -> {
                  ok.setDisable(chosen.isEmpty());
                  preview.setText(
                      chosen.isEmpty()
                          ? "please check the brokers to host the replicas"
                          : "replicas: "
                              + chosen.stream()
                                  .map(String::valueOf)
                                  .collect(Collectors.joining(", "))
                              + " (the first one is the preferred leader)");
                };
            var grid = new GridPane();
            grid.setHgap(15);
            grid.setVgap(8);
            var alive =
                brokers.stream()
                    .filter(b -> !b.offline())
                    .sorted(Comparator.comparingInt(Broker::id))
                    .toList();
            for (var row = 0; row < alive.size(); row++) {
              var broker = alive.get(row);
              var check = new CheckBox("broker " + broker.id());
              var hosted =
                  new Label(
                      Format.plural(broker.topicPartitionPaths().size(), "replica")
                          + ", "
                          + DataSize.Byte.of(
                              broker.topicPartitionPaths().stream()
                                  .mapToLong(TopicPartitionPath::size)
                                  .sum()));
              hosted.getStyleClass().add("text-muted");
              // the names are short, so they are never cut
              check.setMinWidth(Region.USE_PREF_SIZE);
              hosted.setMinWidth(Region.USE_PREF_SIZE);
              var folder = new ComboBox<String>();
              folder.getItems().add(anyFolder);
              folder.getItems().addAll(broker.dataFolders().stream().sorted().toList());
              folder.getSelectionModel().selectFirst();
              folder.setMaxWidth(420);
              folder.disableProperty().bind(check.selectedProperty().not());
              folders.put(broker.id(), folder);
              check
                  .selectedProperty()
                  .addListener(
                      (o, previous, now) -> {
                        if (now) chosen.add(broker.id());
                        else chosen.remove((Integer) broker.id());
                        update.run();
                      });
              grid.add(check, 0, row);
              grid.add(hosted, 1, row);
              grid.add(folder, 2, row);
            }
            update.run();
            var content = new VBox(15, grid, preview);
            dialog.getDialogPane().setContent(content);
            dialog.setTitle("MOVE");
            dialog.setHeaderText(
                "move "
                    + partitions
                    + (partitions == 1 ? " partition" : " partitions")
                    + " to the checked brokers. The replicas on other brokers are removed.");
            Dialogs.style(dialog, null);
            dialog.setResultConverter(
                button ->
                    button == ButtonType.OK
                        ? moveTo(
                            chosen,
                            folders.entrySet().stream()
                                .filter(e -> !anyFolder.equals(e.getValue().getValue()))
                                .collect(
                                    Collectors.toMap(
                                        Map.Entry::getKey, e -> e.getValue().getValue())))
                        : null);
            result.complete(dialog.showAndWait().filter(s -> !s.isEmpty()));
          } catch (Throwable e) {
            result.completeExceptionally(e);
          }
        });
    return result;
  }

  static Node of(Context context) {
    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .quickFilters(
                MapUtils.of(
                    "leaders",
                    STATE_KEY + "=*leader*",
                    "not in-sync",
                    STATE_KEY + "!=*in-sync*",
                    "offline",
                    STATE_KEY + "=*offline*",
                    "hide internal",
                    STATE_KEY + "!=*internal*"))
            .empty("No replicas", "This cluster has no topic yet.")
            .tableRefresher(
                (argument, logger) ->
                    context
                        .admin()
                        .topicNames(true)
                        .thenCompose(context.admin()::clusterInfo)
                        .thenApply(ReplicaNode::allResult))
            .build();
    var secondPart =
        SecondPart.builder()
            .buttonName("MOVE")
            // the chooser of brokers is the confirmation
            .selfConfirmed()
            .action(
                (items, inputs, logger) ->
                    context
                        .admin()
                        .brokers()
                        .thenCompose(brokers -> chooseBrokers(partitions(items).size(), brokers))
                        .thenCompose(
                            moveTo ->
                                moveTo.isEmpty()
                                    ? CompletableFuture.<Void>completedFuture(null)
                                    : tableViewAction(context)
                                        .apply(
                                            items,
                                            Argument.of(List.of(), Map.of(MOVE_BROKER_KEY, moveTo)),
                                            logger)))
            .build();
    return PaneBuilder.of().firstPart(firstPart).secondPart(secondPart).build();
  }
}
