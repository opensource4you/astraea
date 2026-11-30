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

import java.io.FileReader;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.control.ToggleButton;
import javafx.scene.control.ToggleGroup;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.HBox;
import javafx.stage.FileChooser;
import org.astraea.common.DataSize;
import org.astraea.common.MapUtils;
import org.astraea.common.Utils;
import org.astraea.common.consumer.Deserializer;
import org.astraea.common.csv.CsvReader;
import org.astraea.common.json.JsonConverter;
import org.astraea.common.producer.Producer;
import org.astraea.common.producer.Record;
import org.astraea.common.producer.Serializer;
import org.astraea.gui.Context;
import org.astraea.gui.button.SelectBox;
import org.astraea.gui.pane.FirstPart;
import org.astraea.gui.pane.PaneBuilder;
import org.astraea.gui.pane.SecondPart;
import org.astraea.gui.text.EditableText;
import org.astraea.gui.text.TextInput;

/** The pages using GUI as a client to read data from topics or write data to topics. */
final class DataNode {

  private static final String LINE_LIMIT_KEY = "lines";
  private static final int LINE_LIMIT_DEFAULT = 500;

  private static final String TOPIC_NAMES_KEY = "topics";

  private static Node csvNode(Context context) {
    var fileChooser = new FileChooser();
    var firstPart =
        FirstPart.builder()
            .textInputs(
                List.of(
                    TextInput.of(
                        LINE_LIMIT_KEY,
                        EditableText.singleLine()
                            .onlyNumber()
                            .defaultValue(String.valueOf(LINE_LIMIT_DEFAULT))
                            .build())))
            .clickName("OPEN")
            .tableRefresher(
                (argument, logger) -> {
                  var f = fileChooser.showOpenDialog(context.stage());
                  if (f == null) return CompletableFuture.completedStage(List.of());
                  if (!f.isFile())
                    throw new IllegalArgumentException("the file: " + f + " is not file");
                  return CompletableFuture.supplyAsync(
                      () ->
                          Utils.packException(
                              () -> {
                                int limit =
                                    Optional.ofNullable(
                                            argument.nonEmptyTexts().get(LINE_LIMIT_KEY))
                                        .map(Integer::parseInt)
                                        .orElse(LINE_LIMIT_DEFAULT);
                                try (var reader = CsvReader.builder(new FileReader(f)).build()) {
                                  if (!reader.hasNext())
                                    throw new IllegalArgumentException("there is no header");
                                  var header = reader.rawNext();
                                  var result = new ArrayList<Map<String, Object>>(limit);
                                  var count = 0;
                                  while (reader.hasNext()) {
                                    var line = reader.next();
                                    var map = new LinkedHashMap<String, Object>();
                                    for (var index = 0; index < header.size(); ++index) {
                                      if (index < line.size())
                                        map.put(header.get(index), line.get(index));
                                    }
                                    result.add(map);
                                    if (++count >= limit) break;
                                  }
                                  return result;
                                }
                              }));
                })
            .build();
    var secondPart =
        SecondPart.builder()
            .textInputs(
                List.of(
                    TextInput.required(TOPIC_NAMES_KEY, EditableText.singleLine().build()),
                    TextInput.required(
                        "format", EditableText.singleLine().hint("csv or json").build())))
            .buttonName("PUSH")
            .action(
                (records, argument, logger) ->
                    context
                        .admin()
                        .bootstrapServers()
                        .thenApply(
                            s -> {
                              var converter = JsonConverter.defaultConverter();
                              try (var producer =
                                  Producer.builder()
                                      .bootstrapServers(s)
                                      .keySerializer(Serializer.STRING)
                                      .build()) {
                                var topics =
                                    Set.copyOf(
                                        Arrays.asList(
                                            argument
                                                .nonEmptyTexts()
                                                .get(TOPIC_NAMES_KEY)
                                                .split(",")));

                                var isJson = argument.nonEmptyTexts().containsValue("json");
                                records.forEach(
                                    record -> {
                                      var key =
                                          isJson
                                              ? converter.toJson(record)
                                              : record.values().stream()
                                                  .map(Object::toString)
                                                  .collect(Collectors.joining(","));
                                      topics.forEach(
                                          t ->
                                              producer.send(
                                                  Record.builder().topic(t).key(key).build()));
                                    });
                                producer.flush();
                                logger.log("succeed to push " + records.size());
                              }
                              return null;
                            }))
            .build();
    return PaneBuilder.of().firstPart(firstPart).secondPart(secondPart).build();
  }

  static Node readNode(Context context) {
    var timeoutKey = "timeout";
    var stringKey = "string";
    var base64Key = "base64";
    var recordsKey = "records";
    var selectBox = SelectBox.single(List.of(base64Key, stringKey), 2);
    var multiInput =
        List.of(
            TextInput.of(recordsKey, EditableText.singleLine().defaultValue("1").build()),
            TextInput.of(timeoutKey, EditableText.singleLine().defaultValue("3s").build()));
    var firstPart =
        FirstPart.builder()
            .selectBox(selectBox)
            .textInputs(multiInput)
            .clickName("READ")
            .tableRefresher(
                (argument, logger) ->
                    context
                        .admin()
                        .topicNames(false)
                        .thenCompose(context.admin()::topicPartitions)
                        .thenCompose(
                            tps ->
                                context
                                    .admin()
                                    .latestRecords(
                                        tps,
                                        argument.get(recordsKey).map(Integer::parseInt).orElse(1),
                                        argument
                                            .get(timeoutKey)
                                            .map(Utils::toDuration)
                                            .orElse(Duration.ofSeconds(3))))
                        .thenApply(
                            data ->
                                data.entrySet().stream()
                                    .flatMap(
                                        tpRecords ->
                                            tpRecords.getValue().stream()
                                                .map(
                                                    record -> {
                                                      var deser =
                                                          argument
                                                                  .selectedKeys()
                                                                  .contains(base64Key)
                                                              ? Deserializer.BASE64
                                                              : Deserializer.STRING;
                                                      var result =
                                                          new LinkedHashMap<String, Object>();
                                                      result.put("topic", record.topic());
                                                      result.put("partition", record.partition());
                                                      result.put("offset", record.offset());
                                                      result.put(
                                                          "timestamp",
                                                          LocalDateTime.ofInstant(
                                                              Instant.ofEpochMilli(
                                                                  record.timestamp()),
                                                              ZoneId.systemDefault()));
                                                      if (record.key() != null)
                                                        result.put(
                                                            "key",
                                                            deser.deserialize(
                                                                record.topic(),
                                                                record.headers(),
                                                                record.key()));
                                                      if (record.value() != null)
                                                        result.put(
                                                            "value",
                                                            deser.deserialize(
                                                                record.topic(),
                                                                record.headers(),
                                                                record.value()));
                                                      return result;
                                                    }))
                                    .collect(Collectors.toList())))
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }

  /**
   * @return the page to write data. Users can choose to write a single record or the records from
   *     the csv file.
   */
  static Node writeNode(Context context) {
    var root = new BorderPane();
    var group = new ToggleGroup();
    var buttons = new HBox();
    buttons.setAlignment(Pos.CENTER);
    buttons.setPadding(new Insets(15, 15, 0, 15));
    var sources = MapUtils.of("single record", recordNode(context), "csv file", csvNode(context));
    sources.forEach(
        (name, node) -> {
          var button = new ToggleButton(name);
          button.setToggleGroup(group);
          // the styles defined by AtlantaFX
          button.getStyleClass().add(buttons.getChildren().isEmpty() ? "left-pill" : "right-pill");
          button.setOnAction(
              ignored -> {
                // clicking the selected item must not unselect it
                button.setSelected(true);
                root.setCenter(node);
              });
          buttons.getChildren().add(button);
        });
    root.setTop(buttons);
    ((ToggleButton) buttons.getChildren().get(0)).fire();
    return root;
  }

  private static Node recordNode(Context context) {
    var topicKey = "topic";
    var partitionKey = "partition";
    var timestampKey = "timestamp";
    var keyKey = "key";
    var valueKey = "value";
    var multiInput =
        List.of(
            TextInput.required(topicKey, EditableText.singleLine().build()),
            TextInput.of(partitionKey, EditableText.singleLine().build()),
            TextInput.of(timestampKey, EditableText.singleLine().build()),
            TextInput.of(keyKey, EditableText.multiline().build()),
            TextInput.of(valueKey, EditableText.multiline().build()));
    var firstPart =
        FirstPart.builder()
            .textInputs(multiInput)
            .clickName("WRITE")
            .tableRefresher(
                (argument, logger) ->
                    context
                        .admin()
                        .bootstrapServers()
                        .thenCompose(
                            bs -> {
                              try (var producer = Producer.of(bs)) {
                                var topic = argument.nonEmptyTexts().get(topicKey);
                                var builder = Record.builder().topic(topic);
                                argument
                                    .get(partitionKey)
                                    .map(Integer::parseInt)
                                    .ifPresent(builder::partition);
                                argument
                                    .get(timestampKey)
                                    .map(Long::parseLong)
                                    .ifPresent(builder::timestamp);
                                argument
                                    .get(keyKey)
                                    .map(b -> Serializer.STRING.serialize(topic, List.of(), b))
                                    .ifPresent(builder::key);
                                argument
                                    .get(valueKey)
                                    .map(b -> Serializer.STRING.serialize(topic, List.of(), b))
                                    .ifPresent(builder::value);
                                return producer
                                    .send(builder.build())
                                    .thenApply(
                                        metadata -> {
                                          var result = new LinkedHashMap<String, Object>();
                                          result.put("topic", metadata.topic());
                                          result.put("partition", metadata.partition());
                                          result.put("offset", metadata.offset());
                                          metadata
                                              .timestamp()
                                              .ifPresent(
                                                  t ->
                                                      result.put(
                                                          "timestamp",
                                                          LocalDateTime.ofInstant(
                                                              Instant.ofEpochMilli(t),
                                                              ZoneId.systemDefault())));
                                          result.put(
                                              "serializedKeySize",
                                              DataSize.Byte.of(metadata.serializedKeySize()));
                                          result.put(
                                              "serializedValueSize",
                                              DataSize.Byte.of(metadata.serializedValueSize()));
                                          return List.of(result);
                                        });
                              }
                            }))
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }

  private DataNode() {}
}
