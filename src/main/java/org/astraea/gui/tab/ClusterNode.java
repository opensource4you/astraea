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

import java.io.IOException;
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
import java.util.stream.Collectors;
import javafx.geometry.Side;
import javafx.scene.Node;
import javafx.scene.Parent;
import javafx.scene.control.RadioButton;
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

  private static Optional<Path> propertyFile() {
    var tempDir = System.getProperty("java.io.tmpdir");
    if (tempDir == null) return Optional.empty();
    var dir = Path.of(tempDir);
    if (!Files.isDirectory(dir)) return Optional.empty();
    var f = dir.resolve("astraee_gui_json.properties");
    if (Files.isRegularFile(f)) return Optional.of(f);
    return Utils.packException(() -> Optional.of(Files.createFile(f)));
  }

  static Optional<Prop> load() {
    return propertyFile()
        .map(
            f -> {
              try (var input = Files.newInputStream(f)) {
                var bytes = input.readAllBytes();
                if (bytes.length == 0) return Optional.<Prop>empty();
                return Optional.of(
                    JSON_CONVERTER.fromJson(
                        new String(bytes, StandardCharsets.UTF_8), TypeRef.of(Prop.class)));
              } catch (Exception ignored) {
                return Optional.<Prop>empty();
              }
            })
        .orElse(Optional.empty());
  }

  static void save(Prop prop) {
    propertyFile()
        .ifPresent(
            f -> {
              try (var output = Files.newOutputStream(f)) {
                output.write(JSON_CONVERTER.toJson(prop).getBytes(StandardCharsets.UTF_8));
              } catch (IOException ignored) {
                // swallow
              }
            });
  }

  private static Node configNode(Context context) {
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
    var multiInput =
        List.of(
            TextInput.of(
                BOOTSTRAP_SERVERS,
                EditableText.singleLine()
                    .hint("host:port of brokers, like 192.168.0.1:9092")
                    .defaultValue(properties.map(p -> p.bootstrapServers).orElse(null))
                    .build()),
            TextInput.of(
                BROKER_JMX_PORT,
                EditableText.singleLine()
                    .onlyNumber()
                    .hint("optional. needed by the metrics pages")
                    .defaultValue(
                        properties.flatMap(p -> p.brokerJmxPort).map(String::valueOf).orElse(null))
                    .build()),
            TextInput.of(
                WORKER_URL,
                EditableText.singleLine()
                    .hint("optional. host:port for the connector page")
                    .defaultValue(properties.flatMap(p -> p.workerUrl).orElse(null))
                    .disallowEmpty()
                    .build()),
            TextInput.of(
                WORKER_JMX_PORT,
                EditableText.singleLine()
                    .onlyNumber()
                    .hint("optional. needed by the metrics of connectors")
                    .defaultValue(
                        properties.flatMap(p -> p.workerJmxPort).map(String::valueOf).orElse(null))
                    .build()));
    // the saved bootstrap servers must not hide the way to start the local cluster
    var selectBox = SelectBox.single(List.of(EXISTING_CLUSTER, LOCAL_CLUSTER), 2);
    // the fields describe the existing cluster, so they are useless to the local cluster
    ((Parent) selectBox.node())
        .getChildrenUnmodifiable().stream()
            .filter(node -> node instanceof RadioButton)
            .map(node -> (RadioButton) node)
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
    var firstPart =
        FirstPart.builder()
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
                  if (!local) save(prop);
                  var client =
                      prop.workerUrl.map(
                          url ->
                              ConnectorClient.builder()
                                  .url(Utils.packException(() -> new URL("http://" + url)))
                                  .build());
                  // starting the local cluster is slow, so it must not run on the UI thread
                  return CompletableFuture.supplyAsync(
                          () -> local ? context.localCluster() : prop.bootstrapServers)
                      .thenCompose(
                          bootstrapServers -> {
                            var newAdmin = Admin.of(bootstrapServers);
                            return FutureUtils.combine(
                                newAdmin.brokers(),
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
                                  logger.log(
                                      "succeed to connect to "
                                          + (local ? "the local cluster " : "")
                                          + bootstrapServers
                                          + prop.workerUrl.map(url -> " and " + url).orElse(""));
                                  return List.<Map<String, Object>>of();
                                });
                          });
                })
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }

  public static Node of(Context context) {
    return Slide.of(
            Side.TOP, MapUtils.of("setting", settingNode(context), "configs", configNode(context)))
        .node();
  }
}
