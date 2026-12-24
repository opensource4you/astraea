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

import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javafx.application.Platform;
import javafx.geometry.Pos;
import javafx.geometry.Side;
import javafx.scene.Node;
import javafx.scene.Parent;
import javafx.scene.control.Button;
import javafx.scene.control.CheckBox;
import javafx.scene.control.ContextMenu;
import javafx.scene.control.Label;
import javafx.scene.control.MenuItem;
import javafx.scene.control.RadioButton;
import javafx.scene.control.Tooltip;
import javafx.scene.layout.FlowPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.VBox;
import org.astraea.common.FutureUtils;
import org.astraea.common.MapUtils;
import org.astraea.common.Utils;
import org.astraea.common.admin.Admin;
import org.astraea.common.admin.NodeConfigs;
import org.astraea.common.connector.ConnectorClient;
import org.astraea.common.connector.WorkerStatus;
import org.astraea.common.json.JsonConverter;
import org.astraea.common.json.TypeRef;
import org.astraea.gui.Context;
import org.astraea.gui.Format;
import org.astraea.gui.Preferences;
import org.astraea.gui.Ui;
import org.astraea.gui.button.SelectBox;
import org.astraea.gui.pane.FirstPart;
import org.astraea.gui.pane.PaneBuilder;
import org.astraea.gui.pane.SecondPart;
import org.astraea.gui.pane.Slide;
import org.astraea.gui.text.EditableText;
import org.astraea.gui.text.TextInput;

public class ClusterNode {

  private static final JsonConverter JSON_CONVERTER = JsonConverter.defaultConverter();

  static class Prop {
    String bootstrapServers;
    Optional<Integer> brokerJmxPort = Optional.empty();
    Optional<String> workerUrl = Optional.empty();
    Optional<Integer> workerJmxPort = Optional.empty();
  }

  private static final String BOOTSTRAP_SERVERS = "bootstrap servers";
  private static final String BROKER_JMX_PORT = "broker JMX port";

  private static final String WORKER_URL = "Kafka Connect url";
  private static final String WORKER_JMX_PORT = "Kafka Connect JMX port";
  private static final String EXISTING_CLUSTER = "existing cluster";
  private static final String LOCAL_CLUSTER = "local cluster (started by GUI)";

  /** the seconds to wait for the cluster. The unreachable address must not block users */
  private static final int CONNECT_TIMEOUT_SECONDS = 15;

  private static final Pattern SERVER =
      Pattern.compile("^(\\[[0-9a-fA-F:.]+\\]|[^\\s:,\\[\\]/]+):\\d{1,5}$");

  /**
   * @return the reason why the servers are invalid, or null if they are valid
   */
  static String checkServers(String servers) {
    for (var server : servers.split(",")) {
      if (!SERVER.matcher(server.trim()).matches())
        return "\""
            + server.trim()
            + "\" is not host:port. Separate servers by comma, like broker1:9092,broker2:9092";
    }
    return null;
  }

  /**
   * The settings were saved to the temporary folder previously. The file is cleaned by system, and
   * its name has a typo, so the settings are saved to the home folder now.
   */
  private static Optional<Prop> legacy() {
    try {
      var tempDir = System.getProperty("java.io.tmpdir");
      if (tempDir == null) return Optional.empty();
      var file = Path.of(tempDir).resolve("astraee_gui_json.properties");
      if (!Files.isRegularFile(file)) return Optional.empty();
      var bytes = Files.readAllBytes(file);
      if (bytes.length == 0) return Optional.empty();
      var prop =
          JSON_CONVERTER.fromJson(
              new String(bytes, StandardCharsets.UTF_8), TypeRef.of(Prop.class));
      return prop.bootstrapServers == null ? Optional.empty() : Optional.of(prop);
    } catch (Exception ignored) {
      return Optional.empty();
    }
  }

  private static Prop prop(Preferences.Connection connection) {
    var prop = new Prop();
    prop.bootstrapServers = connection.bootstrapServers();
    prop.brokerJmxPort = connection.brokerJmxPort();
    prop.workerUrl = connection.workerUrl();
    prop.workerJmxPort = connection.workerJmxPort();
    return prop;
  }

  /**
   * @return the connection used last time
   */
  static Optional<Prop> load() {
    var connections = Ui.preferences().connections();
    if (connections.isEmpty()) {
      var legacy = legacy();
      legacy.ifPresent(ClusterNode::save);
      return legacy;
    }
    return Optional.of(prop(connections.get(0)));
  }

  static void save(Prop prop) {
    if (prop.bootstrapServers == null || prop.bootstrapServers.isBlank()) return;
    Ui.preferences()
        .remember(
            new Preferences.Connection(
                prop.bootstrapServers, prop.brokerJmxPort, prop.workerUrl, prop.workerJmxPort));
  }

  static Node configNode(Context context) {
    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .tableRefresher(
                (argument, logger) ->
                    context
                        .admin()
                        .clusterConfigs()
                        .thenApply(
                            config -> {
                              var map = new LinkedHashMap<String, Object>();
                              map.put("target", "all brokers");
                              // the configs which are not set yet are listed also, so users can
                              // choose them from the table
                              var all = new TreeMap<String, Object>();
                              NodeConfigs.DYNAMICAL_CONFIGS.forEach(key -> all.put(key, ""));
                              all.putAll(config.raw());
                              map.putAll(all);
                              return List.of(map);
                            }))
            .build();
    var secondPart =
        SecondPart.builder()
            .editableKeys(NodeConfigs.DYNAMICAL_CONFIGS)
            .buttonName("ALTER")
            .action(
                (tables, input, logger) -> {
                  if (input.nonEmptyTexts().isEmpty())
                    throw new IllegalArgumentException(
                        "removing the config of cluster is not supported yet");
                  return context
                      .admin()
                      .setClusterConfigs(input.nonEmptyTexts())
                      .thenAccept(
                          ignored -> logger.log("succeed to alter: " + input.nonEmptyTexts()));
                })
            .build();
    return PaneBuilder.of().firstPart(firstPart).secondPart(secondPart).build();
  }

  public static Node settingNode(Context context) {
    var properties = load();
    var bootstrap =
        TextInput.of(
            BOOTSTRAP_SERVERS,
            EditableText.singleLine()
                .hint("host:port of brokers, like 192.168.0.1:9092")
                .defaultValue(properties.map(p -> p.bootstrapServers).orElse(null))
                .validator(ClusterNode::checkServers)
                .build());
    var brokerJmx =
        TextInput.of(
            BROKER_JMX_PORT,
            EditableText.singleLine()
                .onlyNumber()
                .hint("optional. needed by the metrics pages")
                .defaultValue(
                    properties.flatMap(p -> p.brokerJmxPort).map(String::valueOf).orElse(null))
                .build());
    var worker =
        TextInput.of(
            WORKER_URL,
            EditableText.singleLine()
                .hint("optional. host:port of Kafka Connect for the connector page")
                .defaultValue(properties.flatMap(p -> p.workerUrl).orElse(null))
                .validator(ClusterNode::checkServers)
                .build());
    var workerJmx =
        TextInput.of(
            WORKER_JMX_PORT,
            EditableText.singleLine()
                .onlyNumber()
                .hint("optional. needed by the metrics of connectors")
                .defaultValue(
                    properties.flatMap(p -> p.workerJmxPort).map(String::valueOf).orElse(null))
                .build());
    var multiInput = List.of(bootstrap, brokerJmx, worker, workerJmx);
    // the saved bootstrap servers must not hide the way to start the local cluster
    var selectBox = SelectBox.single(List.of(EXISTING_CLUSTER, LOCAL_CLUSTER), 2);
    var radios =
        ((Parent) selectBox.node())
            .getChildrenUnmodifiable().stream()
                .filter(node -> node instanceof RadioButton)
                .map(node -> (RadioButton) node)
                .toList();
    // the fields describe the existing cluster, so they are useless to the local cluster
    radios.stream()
        .filter(button -> button.getText().equals(LOCAL_CLUSTER))
        .forEach(
            button ->
                button
                    .selectedProperty()
                    .addListener(
                        (o, previous, local) ->
                            multiInput.forEach(
                                input -> {
                                  if (local) input.disable();
                                  else input.enable();
                                })));

    // ---------------------------------[recent connections]---------------------------------//
    var recent = new FlowPane(8, 8);
    var recentTitle = new Label("recent connections");
    recentTitle.getStyleClass().add("form-description");
    var recentBox = new VBox(8, recentTitle, recent);
    var showRecent = new AtomicReference<Runnable>(() -> {});
    showRecent.set(
        () -> {
          var connections = Ui.preferences().connections();
          recent
              .getChildren()
              .setAll(
                  connections.stream()
                      .map(
                          connection -> {
                            var chip = new Button(connection.bootstrapServers());
                            chip.getStyleClass().add("chip");
                            chip.setTooltip(
                                new Tooltip(
                                    "click to fill the form\n"
                                        + connection
                                            .brokerJmxPort()
                                            .map(p -> "broker JMX port: " + p + "\n")
                                            .orElse("")
                                        + connection
                                            .workerUrl()
                                            .map(u -> "Kafka Connect: " + u + "\n")
                                            .orElse("")
                                        + "right-click to forget it"));
                            chip.setOnAction(
                                ignored -> {
                                  radios.stream()
                                      .filter(b -> b.getText().equals(EXISTING_CLUSTER))
                                      .forEach(b -> b.setSelected(true));
                                  bootstrap.value(connection.bootstrapServers());
                                  brokerJmx.value(
                                      connection.brokerJmxPort().map(String::valueOf).orElse(""));
                                  worker.value(connection.workerUrl().orElse(""));
                                  workerJmx.value(
                                      connection.workerJmxPort().map(String::valueOf).orElse(""));
                                });
                            var forget = new MenuItem("forget this connection");
                            forget.setOnAction(
                                ignored -> {
                                  Ui.preferences().forget(connection.bootstrapServers());
                                  showRecent.get().run();
                                });
                            chip.setContextMenu(new ContextMenu(forget));
                            return (Node) chip;
                          })
                      .toList());
          recentBox.setVisible(!connections.isEmpty());
          recentBox.setManaged(!connections.isEmpty());
        });
    Runnable refreshRecent = () -> showRecent.get().run();
    refreshRecent.run();

    var auto = new CheckBox("connect to the latest cluster automatically at startup");
    auto.setSelected(Ui.preferences().get(Preferences.AUTO_CONNECT, false));
    auto.selectedProperty()
        .addListener((o, previous, now) -> Ui.preferences().set(Preferences.AUTO_CONNECT, now));
    var disconnect = new Button("DISCONNECT");
    disconnect.getStyleClass().add("button-outlined");
    disconnect.setOnAction(
        ignored -> {
          context.disconnect();
          Ui.notifier().info("disconnected from the cluster");
        });
    Runnable connectionChanged =
        () -> {
          var connected = context.cluster().isPresent();
          disconnect.setVisible(connected);
          disconnect.setManaged(connected);
          refreshRecent.run();
        };
    context.onConnectionChange(
        () -> {
          if (Platform.isFxApplicationThread()) connectionChanged.run();
          else Platform.runLater(connectionChanged);
        });
    disconnect.setVisible(false);
    disconnect.setManaged(false);
    var spacer = new Region();
    HBox.setHgrow(spacer, Priority.ALWAYS);
    var options = new HBox(12, auto, spacer, disconnect);
    options.setAlignment(Pos.CENTER_LEFT);
    var top = new VBox(14, recentBox, options);
    top.setMaxWidth(760);

    var firstPart =
        FirstPart.builder()
            .description(
                "Connect to an existing Kafka cluster by its bootstrap servers. The local cluster"
                    + " is a single broker started inside this application. It is handy for"
                    + " trying things, and its data is deleted when the application exits.")
            .selectBox(selectBox)
            .textInputs(multiInput)
            .clickName("CONNECT")
            .tableRefresher(
                (argument, logger) -> {
                  var localSelected = argument.selectedKeys().contains(LOCAL_CLUSTER);
                  // the disabled fields are ignored
                  var texts = localSelected ? Map.<String, String>of() : argument.nonEmptyTexts();
                  var prop = new Prop();
                  prop.bootstrapServers = texts.get(BOOTSTRAP_SERVERS);
                  prop.brokerJmxPort =
                      Optional.ofNullable(texts.get(BROKER_JMX_PORT)).map(Integer::parseInt);
                  prop.workerUrl = Optional.ofNullable(texts.get(WORKER_URL));
                  prop.workerJmxPort =
                      Optional.ofNullable(texts.get(WORKER_JMX_PORT)).map(Integer::parseInt);
                  // the local cluster gets started if there is no bootstrap servers
                  var local = localSelected || prop.bootstrapServers == null;
                  var client =
                      prop.workerUrl.map(
                          url ->
                              ConnectorClient.builder()
                                  .url(Utils.packException(() -> new URL("http://" + url)))
                                  .build());
                  if (local) logger.log("starting the local cluster ...");
                  // starting the local cluster is slow, so it must not run on the UI thread
                  return CompletableFuture.supplyAsync(
                          () -> local ? context.localCluster() : prop.bootstrapServers)
                      .thenCompose(
                          bootstrapServers -> {
                            var newAdmin = Admin.of(bootstrapServers);
                            return FutureUtils.combine(
                                    // the unreachable address must not block users for a long time
                                    newAdmin
                                        .brokers()
                                        .toCompletableFuture()
                                        .orTimeout(CONNECT_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                                    client
                                        .map(ConnectorClient::activeWorkers)
                                        .orElse(CompletableFuture.completedFuture(List.of())),
                                    (brokers, workers) -> {
                                      context.replace(newAdmin);
                                      client.ifPresent(context::replace);
                                      prop.brokerJmxPort.ifPresent(context::brokerJmxPort);
                                      prop.workerJmxPort.ifPresent(context::workerJmxPort);
                                      context.addBrokerClients(brokers);
                                      context.addWorkerClients(
                                          workers.stream()
                                              .map(WorkerStatus::hostname)
                                              .collect(Collectors.toSet()));
                                      if (!local) save(prop);
                                      context.connected(
                                          local
                                              ? "local cluster " + bootstrapServers
                                              : bootstrapServers,
                                          brokers.size());
                                      logger.log(
                                          "succeed to connect to "
                                              + (local ? "the local cluster " : "")
                                              + bootstrapServers
                                              + prop.workerUrl
                                                  .map(url -> " and " + url)
                                                  .orElse(""));
                                      // the overview is the first thing users want to see
                                      Ui.open("overview");
                                      return List.<Map<String, Object>>of();
                                    })
                                .toCompletableFuture()
                                .exceptionallyCompose(
                                    e -> {
                                      // the client keeps retrying, so it must be closed
                                      CompletableFuture.runAsync(newAdmin::close);
                                      return CompletableFuture.failedFuture(
                                          new IllegalArgumentException(
                                              "failed to connect to "
                                                  + bootstrapServers
                                                  + ". "
                                                  + Format.message(e)));
                                    });
                          });
                })
            .build();
    return PaneBuilder.of().top(top).firstPart(firstPart).build();
  }

  public static Node of(Context context) {
    return Slide.of(Side.TOP, MapUtils.of("connection", settingNode(context))).node();
  }
}
