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

import java.io.FileReader;
import java.nio.charset.StandardCharsets;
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
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import javafx.geometry.Side;
import javafx.scene.Node;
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
import org.astraea.gui.Logger;
import org.astraea.gui.button.SelectBox;
import org.astraea.gui.pane.FirstPart;
import org.astraea.gui.pane.PaneBuilder;
import org.astraea.gui.pane.SecondPart;
import org.astraea.gui.pane.Slide;
import org.astraea.gui.text.EditableText;
import org.astraea.gui.text.TextInput;

/** The pages using GUI as a client to read data from topics or write data to topics. */
public final class DataNode {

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
                        .thenAcceptAsync(
                            servers ->
                                logger.log(
                                    pushCsv(
                                        servers,
                                        records,
                                        Set.copyOf(
                                            Arrays.asList(
                                                argument
                                                    .nonEmptyTexts()
                                                    .get(TOPIC_NAMES_KEY)
                                                    .split(","))),
                                        argument.nonEmptyTexts().containsValue("json")))))
            .build();
    return PaneBuilder.of().firstPart(firstPart).secondPart(secondPart).build();
  }

  static String pushCsv(
      String bootstrapServers,
      List<Map<String, Object>> records,
      Set<String> topics,
      boolean isJson) {
    record Delivery(int row, String topic, CompletableFuture<?> result) {}
    var converter = JsonConverter.defaultConverter();
    long succeeded = 0;
    long failed = 0;
    String firstFailure = null;
    Throwable cause = null;
    try (var producer =
        Producer.builder()
            .bootstrapServers(bootstrapServers)
            .keySerializer(Serializer.STRING)
            .build()) {
      var rows = records.iterator();
      var row = 0;
      var stopped = false;
      while (!stopped && rows.hasNext()) {
        // Keep sends pipelined without retaining every delivery in a large CSV import.
        var pending = new ArrayList<Delivery>();
        do {
          var record = rows.next();
          row++;
          var key =
              isJson
                  ? converter.toJson(record)
                  : record.values().stream().map(Object::toString).collect(Collectors.joining(","));
          for (var topic : topics) {
            try {
              var result = producer.send(Record.builder().topic(topic).key(key).build());
              pending.add(new Delivery(row, topic, result.toCompletableFuture()));
            } catch (RuntimeException e) {
              pending.add(new Delivery(row, topic, CompletableFuture.failedFuture(e)));
              stopped = true;
              break;
            }
          }
        } while (!stopped && rows.hasNext() && pending.size() < 256);
        for (var delivery : pending) {
          try {
            delivery.result().join();
            succeeded++;
          } catch (CompletionException e) {
            failed++;
            if (firstFailure == null) {
              firstFailure = "selected row " + delivery.row() + " for topic " + delivery.topic();
              cause = e.getCause();
            }
          }
        }
      }
      if (firstFailure != null) {
        long skipped = (long) records.size() * topics.size() - succeeded - failed;
        throw new IllegalStateException(
            "CSV push: "
                + succeeded
                + " succeeded, "
                + failed
                + " failed"
                + (skipped == 0 ? "" : ", " + skipped + " not attempted")
                + ". First failure at "
                + firstFailure
                + ": "
                + cause,
            cause);
      }
      return "succeed to push " + succeeded;
    }
  }

  private static Node readNode(Context context) {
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

  private static Node writeNode(Context context) {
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

  /**
   * @param text the size described by users
   * @return the bytes of size
   */
  static long bytes(String text) {
    try {
      var bytes = DataSize.of(text.trim()).bytes();
      if (bytes <= 0) throw new IllegalArgumentException("the size must be bigger than zero");
      return bytes;
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "invalid size: \"" + text + "\". Please use the format like 500MB or 1GB");
    }
  }

  /**
   * write the random data to the topic. The random data is hard to compress, so the size on disk is
   * close to the expected size.
   *
   * @param bootstrapServers to connect. It is resolved by the writer thread
   * @param topic to write
   * @param totalBytes the total size of values
   * @param recordBytes the size of each value
   * @param keys the number of distinct keys. Zero means the records have no key
   * @param logger to show the progress
   * @return the summary of written data. Cancelling the future stops the writes.
   */
  static CompletableFuture<List<Map<String, Object>>> generate(
      CompletionStage<String> bootstrapServers,
      String topic,
      long totalBytes,
      int recordBytes,
      int keys,
      Logger logger) {
    var result = new CompletableFuture<List<Map<String, Object>>>();
    var thread =
        new Thread(
            () -> {
              var failure = new AtomicReference<Throwable>();
              var start = System.nanoTime();
              var sentBytes = 0L;
              var records = 0L;
              try (var producer = Producer.of(bootstrapServers.toCompletableFuture().join())) {
                var random = new Random();
                var nextReport = totalBytes / 10;
                while (sentBytes < totalBytes && !result.isDone() && failure.get() == null) {
                  var value = new byte[(int) Math.min(recordBytes, totalBytes - sentBytes)];
                  random.nextBytes(value);
                  var builder = Record.builder().topic(topic).value(value);
                  if (keys > 0)
                    builder.key(("key-" + (records % keys)).getBytes(StandardCharsets.UTF_8));
                  producer
                      .send(builder.build())
                      .whenComplete(
                          (metadata, e) -> {
                            if (e != null) failure.compareAndSet(null, e);
                          });
                  sentBytes += value.length;
                  records += 1;
                  if (sentBytes >= nextReport && sentBytes < totalBytes) {
                    logger.log(progress(sentBytes, totalBytes, System.nanoTime() - start));
                    nextReport += totalBytes / 10;
                  }
                }
                // closing producer waits for all sent records
              } catch (Throwable e) {
                failure.compareAndSet(null, e);
              }
              var elapsed = System.nanoTime() - start;
              if (failure.get() != null) {
                result.completeExceptionally(failure.get());
                return;
              }
              if (result.isCancelled()) {
                logger.log("stopped. " + progress(sentBytes, totalBytes, elapsed));
                return;
              }
              var row = new LinkedHashMap<String, Object>();
              row.put("topic", topic);
              row.put("records", records);
              row.put("size", DataSize.Byte.of(sentBytes));
              row.put("elapsed", String.format("%.1fs", elapsed / 1_000_000_000D));
              row.put("rate", rate(sentBytes, elapsed));
              result.complete(List.of(row));
            },
            "astraea-data-generator");
    thread.setDaemon(true);
    thread.start();
    return result;
  }

  private static String rate(long bytes, long elapsedNanos) {
    return DataSize.Byte.of((long) (bytes / Math.max(0.001, elapsedNanos / 1_000_000_000D))) + "/s";
  }

  private static String progress(long sentBytes, long totalBytes, long elapsedNanos) {
    return "wrote "
        + DataSize.Byte.of(sentBytes)
        + " of "
        + DataSize.Byte.of(totalBytes)
        + " ("
        + (sentBytes * 100 / totalBytes)
        + "%, "
        + rate(sentBytes, elapsedNanos)
        + ")";
  }

  private static Node generateNode(Context context) {
    var topicKey = "topic";
    var sizeKey = "size";
    var recordSizeKey = "record size";
    var keysKey = "keys";
    var multiInput =
        List.of(
            TextInput.required(topicKey, EditableText.singleLine().build()),
            TextInput.required(
                sizeKey, EditableText.singleLine().hint("total size, like 500MB or 1GB").build()),
            TextInput.of(recordSizeKey, EditableText.singleLine().defaultValue("1KB").build()),
            TextInput.of(
                keysKey,
                EditableText.singleLine()
                    .onlyNumber()
                    .hint("number of distinct keys. empty means no key")
                    .build()));
    var firstPart =
        FirstPart.builder()
            .textInputs(multiInput)
            .clickName("GENERATE")
            .cancellable()
            .confirmation(
                argument -> {
                  var total = bytes(argument.nonEmptyTexts().get(sizeKey));
                  var record = bytes(argument.get(recordSizeKey).orElse("1KB"));
                  return "write "
                      + DataSize.Byte.of(total)
                      + " of random data (about "
                      + Math.max(1, total / record)
                      + " records) to topic \""
                      + argument.nonEmptyTexts().get(topicKey)
                      + "\"?";
                })
            .tableRefresher(
                (argument, logger) -> {
                  var topic = argument.nonEmptyTexts().get(topicKey);
                  var total = bytes(argument.nonEmptyTexts().get(sizeKey));
                  var record = bytes(argument.get(recordSizeKey).orElse("1KB"));
                  if (record > Integer.MAX_VALUE)
                    throw new IllegalArgumentException("the record size is too large");
                  var keys = argument.get(keysKey).map(Integer::parseInt).orElse(0);
                  // the returned future must be the one created by generate, since cancelling it
                  // is the only way to stop the writes
                  return generate(
                      context.admin().bootstrapServers(), topic, total, (int) record, keys, logger);
                })
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }

  public static Node of(Context context) {
    return Slide.of(
            Side.TOP,
            MapUtils.of(
                "read", readNode(context),
                "write", writeNode(context),
                "import csv", csvNode(context),
                "generate", generateNode(context)))
        .node();
  }

  private DataNode() {}
}
