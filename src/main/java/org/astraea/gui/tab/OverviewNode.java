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

import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javafx.application.Platform;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.control.Button;
import javafx.scene.control.Label;
import javafx.scene.control.ProgressBar;
import javafx.scene.control.ScrollPane;
import javafx.scene.control.Tooltip;
import javafx.scene.layout.FlowPane;
import javafx.scene.layout.GridPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.StackPane;
import javafx.scene.layout.VBox;
import org.astraea.common.DataSize;
import org.astraea.common.FutureUtils;
import org.astraea.common.admin.Admin;
import org.astraea.common.admin.Broker;
import org.astraea.common.admin.Partition;
import org.astraea.common.admin.QuorumInfo;
import org.astraea.common.admin.TopicPartitionPath;
import org.astraea.gui.Context;
import org.astraea.gui.Format;
import org.astraea.gui.NotConnectedException;
import org.astraea.gui.Ui;
import org.astraea.gui.pane.EmptyState;
import org.astraea.gui.pane.Hooks;
import org.astraea.gui.tab.health.HealthNode;
import org.kordamp.ikonli.feather.Feather;
import org.kordamp.ikonli.javafx.FontIcon;

/**
 * The first page users see after connecting to a cluster. It answers the questions asked most
 * frequently: how big is the cluster, is it healthy, and are the brokers balanced. Each number
 * leads to the page showing the details.
 */
public final class OverviewNode {

  /** the load of a broker */
  record Load(
      int id,
      String host,
      boolean controller,
      boolean offline,
      long leaders,
      long replicas,
      long size) {}

  /**
   * @param activeController the id of active controller. It is negative if the cluster does not
   *     tell
   */
  record Summary(
      int brokers,
      int offlineBrokers,
      int voters,
      int activeController,
      int topics,
      int internalTopics,
      int partitions,
      int replicas,
      int groups,
      long size,
      long noLeader,
      long underReplicated,
      long notWritable,
      List<Load> loads) {}

  static Summary summary(
      List<Broker> liveBrokers,
      List<Partition> partitions,
      Collection<String> internalTopics,
      int groups,
      List<Map<String, Object>> badPartitions,
      Optional<QuorumInfo> quorum) {
    // the dead brokers are not listed by the cluster, but they still own the replicas
    var known = liveBrokers.stream().map(Broker::id).collect(Collectors.toSet());
    var brokers =
        Stream.concat(
                liveBrokers.stream(),
                partitions.stream()
                    .flatMap(p -> p.replicas().stream())
                    .map(Broker::id)
                    .filter(id -> !known.contains(id))
                    .distinct()
                    .map(id -> Broker.of(id, "", -1)))
            .toList();
    var loads =
        brokers.stream()
            .sorted(Comparator.comparingInt(Broker::id))
            .map(
                broker ->
                    new Load(
                        broker.id(),
                        broker.offline() ? "" : broker.host() + ":" + broker.port(),
                        quorum.map(q -> q.leaderId() == broker.id()).orElse(broker.isController()),
                        broker.offline(),
                        partitions.stream()
                            .filter(p -> p.leaderId().map(id -> id == broker.id()).orElse(false))
                            .count(),
                        partitions.stream()
                            .filter(p -> p.replicas().stream().anyMatch(b -> b.id() == broker.id()))
                            .count(),
                        broker.topicPartitionPaths().stream()
                            .mapToLong(TopicPartitionPath::size)
                            .sum()))
            .toList();
    var topics = partitions.stream().map(Partition::topic).distinct().toList();
    return new Summary(
        brokers.size(),
        (int) brokers.stream().filter(Broker::offline).count(),
        quorum.map(q -> q.voters().size()).orElse(0),
        quorum.map(QuorumInfo::leaderId).orElse(-1),
        topics.size(),
        (int) topics.stream().filter(internalTopics::contains).count(),
        partitions.size(),
        partitions.stream().mapToInt(p -> p.replicas().size()).sum(),
        groups,
        loads.stream().mapToLong(Load::size).sum(),
        count(badPartitions, "no leader"),
        count(badPartitions, "under replicated"),
        count(badPartitions, "not writable"),
        loads);
  }

  private static long count(List<Map<String, Object>> rows, String key) {
    return rows.stream().filter(row -> Boolean.TRUE.equals(row.get(key))).count();
  }

  static CompletionStage<Summary> load(Admin admin) {
    // the old cluster has no quorum
    CompletionStage<Optional<QuorumInfo>> quorumInfo =
        admin
            .quorumInfo()
            .<Optional<QuorumInfo>>thenApply(Optional::of)
            .exceptionally(e -> Optional.empty());
    return admin
        .topicNames(true)
        .thenCompose(
            names ->
                FutureUtils.combine(
                    admin.brokers(),
                    admin.partitions(names),
                    admin.internalTopicNames(),
                    admin.groupIds(),
                    HealthNode.badPartitions(admin),
                    quorumInfo,
                    (brokers, partitions, internal, groups, bad, quorum) ->
                        summary(
                            brokers,
                            partitions,
                            internal,
                            groups.values().stream().mapToInt(Collection::size).sum(),
                            bad,
                            quorum)));
  }

  private static Node card(
      String title, String value, String subtitle, String tone, Runnable action) {
    var titleLabel = new Label(title);
    titleLabel.getStyleClass().add("card-title");
    var valueLabel = new Label(value);
    valueLabel.getStyleClass().add("card-value");
    var subtitleLabel = new Label(subtitle);
    subtitleLabel.getStyleClass().add("card-subtitle");
    subtitleLabel.setWrapText(true);
    var card = new VBox(4, titleLabel, valueLabel, subtitleLabel);
    card.getStyleClass().add("card");
    if (!tone.isEmpty()) card.getStyleClass().add("card-" + tone);
    card.setPrefWidth(190);
    card.setMinHeight(112);
    if (action != null) {
      card.getStyleClass().add("card-link");
      card.setOnMouseClicked(ignored -> action.run());
      Tooltip.install(card, new Tooltip("click to see the details"));
    }
    return card;
  }

  private static Label section(String text) {
    var label = new Label(text);
    label.getStyleClass().add("section-title");
    return label;
  }

  private static Node bar(long value, long max, String text) {
    var bar = new ProgressBar(max <= 0 ? 0 : (double) value / (double) max);
    bar.setPrefWidth(150);
    bar.getStyleClass().add("small");
    var label = new Label(text);
    label.getStyleClass().add("text-muted");
    var box = new HBox(8, bar, label);
    box.setAlignment(Pos.CENTER_LEFT);
    return box;
  }

  private static Node content(Summary summary) {
    var numbers = new FlowPane(12, 12);
    numbers
        .getChildren()
        .setAll(
            card(
                "Brokers",
                String.valueOf(summary.brokers()),
                summary.offlineBrokers() > 0
                    ? summary.offlineBrokers()
                        + " offline: "
                        + summary.loads().stream()
                            .filter(Load::offline)
                            .map(load -> String.valueOf(load.id()))
                            .collect(Collectors.joining(", "))
                    : "all online",
                summary.offlineBrokers() > 0 ? "danger" : "",
                () -> Ui.navigator().open("broker", "brokers", null)),
            card(
                "Controllers",
                summary.voters() > 0 ? String.valueOf(summary.voters()) : "-",
                summary.activeController() >= 0
                    ? "active controller: " + summary.activeController()
                    : "the quorum is unknown",
                "",
                () -> Ui.navigator().open("quorum", "nodes", null)),
            card(
                "Topics",
                Format.text("topics", summary.topics()),
                summary.internalTopics() + " internal",
                "",
                () -> Ui.navigator().open("topic", "topics", null)),
            card(
                "Partitions",
                Format.text("partitions", summary.partitions()),
                Format.text("replicas", summary.replicas()) + " replicas",
                "",
                () -> Ui.navigator().open("topic", "partitions", null)),
            card(
                "Groups",
                Format.text("groups", summary.groups()),
                "consumer and share groups",
                "",
                () -> Ui.navigator().open("client", "groups", null)),
            card(
                "Data",
                DataSize.Byte.of(summary.size()).toString(),
                "the size of all replicas",
                "",
                () -> Ui.navigator().open("broker", "folders", null)));

    var health = new FlowPane(12, 12);
    health
        .getChildren()
        .setAll(
            card(
                "No leader",
                String.valueOf(summary.noLeader()),
                "partitions which can't be read or written",
                summary.noLeader() > 0 ? "danger" : "success",
                () -> Ui.navigator().open("topic", "partitions", "leader=")),
            card(
                "Not writable",
                String.valueOf(summary.notWritable()),
                "in-sync replicas are fewer than min.insync.replicas",
                summary.notWritable() > 0 ? "danger" : "success",
                () -> Ui.open("health")),
            card(
                "Under replicated",
                String.valueOf(summary.underReplicated()),
                "partitions losing some in-sync replicas",
                summary.underReplicated() > 0 ? "warning" : "success",
                () -> Ui.open("health")));

    var grid = new GridPane();
    grid.setHgap(28);
    grid.setVgap(10);
    grid.getStyleClass().add("card");
    var column = 0;
    for (var header : List.of("broker", "leaders", "replicas", "size")) {
      var label = new Label(header);
      label.getStyleClass().add("card-title");
      grid.add(label, column++, 0);
    }
    var maxLeaders = summary.loads().stream().mapToLong(Load::leaders).max().orElse(0);
    var maxReplicas = summary.loads().stream().mapToLong(Load::replicas).max().orElse(0);
    var maxSize = summary.loads().stream().mapToLong(Load::size).max().orElse(0);
    var row = 1;
    for (var load : summary.loads()) {
      var name = new Label("broker " + load.id());
      name.getStyleClass().add("broker-name");
      var host = new Label(load.host());
      host.getStyleClass().add("text-muted");
      var title = new HBox(8, name, host);
      title.setAlignment(Pos.CENTER_LEFT);
      if (load.controller()) title.getChildren().add(tag("controller", "tag-accent"));
      if (load.offline()) title.getChildren().add(tag("offline", "tag-danger"));
      grid.add(title, 0, row);
      grid.add(bar(load.leaders(), maxLeaders, Format.text("leaders", load.leaders())), 1, row);
      grid.add(bar(load.replicas(), maxReplicas, Format.text("replicas", load.replicas())), 2, row);
      grid.add(bar(load.size(), maxSize, DataSize.Byte.of(load.size()).toString()), 3, row);
      row += 1;
    }
    var box =
        new VBox(
            14,
            numbers,
            section("Partition health"),
            health,
            section("Load of brokers"),
            new HBox(grid));
    box.getStyleClass().add("overview");
    var scroll = new ScrollPane(box);
    scroll.setFitToWidth(true);
    scroll.getStyleClass().add("overview-scroll");
    return scroll;
  }

  private static Label tag(String text, String style) {
    var tag = new Label(text);
    tag.getStyleClass().addAll("tag", style);
    return tag;
  }

  public static Node of(Context context) {
    var updated = new Label();
    updated.getStyleClass().add("total-label");
    var refresh = new Button("REFRESH");
    refresh.setGraphic(new FontIcon(Feather.REFRESH_CW));
    refresh.getStyleClass().add("accent");
    refresh.setTooltip(new Tooltip("reload the data (F5)"));
    var spacer = new Region();
    HBox.setHgrow(spacer, Priority.ALWAYS);
    var toolbar = new HBox(10, updated, spacer, refresh);
    toolbar.setAlignment(Pos.CENTER_LEFT);
    var holder = new StackPane();
    VBox.setVgrow(holder, Priority.ALWAYS);
    var root = new VBox(12, toolbar, holder);
    root.getStyleClass().add("page");

    var loading = new AtomicBoolean(false);
    Runnable reload =
        () -> {
          if (!loading.compareAndSet(false, true)) return;
          refresh.setDisable(true);
          final CompletionStage<Summary> stage;
          try {
            stage = load(context.admin());
          } catch (NotConnectedException e) {
            loading.set(false);
            refresh.setDisable(false);
            updated.setText("");
            holder
                .getChildren()
                .setAll(
                    EmptyState.of(
                        Feather.WIFI_OFF,
                        "Not connected",
                        "Choose a cluster first, and then this page shows its size and health.",
                        "Go to connection",
                        () -> Ui.open("connection")));
            return;
          }
          stage.whenComplete(
              (summary, error) ->
                  Platform.runLater(
                      () -> {
                        loading.set(false);
                        refresh.setDisable(false);
                        if (error != null) {
                          Ui.notifier().record(Format.message(error), Format.unwrap(error));
                          holder
                              .getChildren()
                              .setAll(
                                  EmptyState.of(
                                      Feather.ALERT_TRIANGLE,
                                      "Failed to load",
                                      Format.message(error),
                                      "Retry",
                                      refresh::fire));
                          return;
                        }
                        updated.setText(
                            "updated at " + LocalTime.now().truncatedTo(ChronoUnit.SECONDS));
                        holder.getChildren().setAll(content(summary));
                        Ui.badge(
                            "health",
                            (int)
                                (summary.noLeader()
                                    + summary.notWritable()
                                    + summary.underReplicated()));
                      }));
        };
    refresh.setOnAction(ignored -> reload.run());
    Hooks.register(root, Hooks.SHOWN, reload);
    Hooks.register(root, Hooks.REFRESH, reload);
    return root;
  }

  private OverviewNode() {}
}
