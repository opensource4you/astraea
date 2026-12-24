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
package org.astraea.gui;

import java.awt.image.BufferedImage;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import javafx.application.Platform;
import javafx.scene.Node;
import javafx.scene.Scene;
import javafx.scene.control.Button;
import javafx.scene.control.TabPane;
import javafx.scene.control.TextField;
import javafx.scene.control.ToggleButton;
import javafx.scene.layout.BorderPane;
import javafx.stage.Stage;
import javax.imageio.ImageIO;
import org.astraea.common.admin.Admin;
import org.astraea.common.consumer.Consumer;
import org.astraea.common.consumer.ConsumerConfigs;
import org.astraea.common.producer.Producer;
import org.astraea.common.producer.Record;
import org.astraea.it.Service;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/** Walk through all pages of GUI and save the screenshots. It needs a display (xvfb is fine). */
public class ScreenshotTest {

  private static <T> T onFx(Supplier<T> supplier) throws Exception {
    var future = new CompletableFuture<T>();
    Platform.runLater(
        () -> {
          try {
            future.complete(supplier.get());
          } catch (Throwable e) {
            future.completeExceptionally(e);
          }
        });
    return future.get(60, TimeUnit.SECONDS);
  }

  private static void sleep(long ms) throws InterruptedException {
    TimeUnit.MILLISECONDS.sleep(ms);
  }

  private static void snapshot(Scene scene, Path dir, String name) throws Exception {
    var image = onFx(() -> scene.snapshot(null));
    var width = (int) image.getWidth();
    var height = (int) image.getHeight();
    var buffered = new BufferedImage(width, height, BufferedImage.TYPE_INT_ARGB);
    var reader = image.getPixelReader();
    for (var y = 0; y < height; y++)
      for (var x = 0; x < width; x++) buffered.setRGB(x, y, reader.getArgb(x, y));
    ImageIO.write(buffered, "png", dir.resolve(name + ".png").toFile());
    System.out.println("saved the screenshot: " + name);
  }

  static void seed(String bootstrapServers) {
    try (var admin = Admin.of(bootstrapServers)) {
      Map.of("orders", 6, "payments", 3, "user-events", 12, "audit-log", 1, "inventory", 4)
          .forEach(
              (topic, partitions) ->
                  admin
                      .creator()
                      .topic(topic)
                      .numberOfPartitions(partitions)
                      .numberOfReplicas((short) (topic.equals("inventory") ? 1 : 3))
                      .run()
                      .toCompletableFuture()
                      .join());
      org.astraea.common.Utils.sleep(Duration.ofSeconds(3));
      try (var producer = Producer.of(bootstrapServers)) {
        for (var index = 0; index < 600; index++) {
          var topic = List.of("orders", "payments", "user-events", "inventory").get(index % 4);
          producer.send(
              Record.builder()
                  .topic(topic)
                  .key(("key-" + (index % 50)).getBytes(StandardCharsets.UTF_8))
                  .value(
                      ("{\"id\":"
                              + index
                              + ",\"customer\":\"user-"
                              + (index % 37)
                              + "\",\"amount\":"
                              + (index * 7 % 500)
                              + ",\"currency\":\"TWD\",\"tags\":[\"web\",\"vip\"]}")
                          .getBytes(StandardCharsets.UTF_8))
                  .build());
        }
        producer.flush();
      }
      Map.of("billing-service", "orders", "fraud-detector", "payments", "analytics", "user-events")
          .forEach(
              (group, topic) -> {
                try (var consumer =
                    Consumer.forTopics(Set.of(topic))
                        .bootstrapServers(bootstrapServers)
                        .config(ConsumerConfigs.GROUP_ID_CONFIG, group)
                        .config(
                            ConsumerConfigs.AUTO_OFFSET_RESET_CONFIG,
                            ConsumerConfigs.AUTO_OFFSET_RESET_EARLIEST)
                        .build()) {
                  consumer.poll(Duration.ofSeconds(5));
                  consumer.commitOffsets(Duration.ofSeconds(5));
                }
              });
      // the lag of groups
      try (var producer = Producer.of(bootstrapServers)) {
        for (var index = 0; index < 120; index++)
          producer.send(
              Record.builder()
                  .topic(index % 2 == 0 ? "orders" : "user-events")
                  .value(("late-" + index).getBytes(StandardCharsets.UTF_8))
                  .build());
        producer.flush();
      }
    }
  }

  @Test
  @EnabledIfSystemProperty(named = "astraea.screenshots", matches = ".+")
  void capture() throws Exception {
    var dir = Path.of(System.getProperty("astraea.screenshots"));
    Files.createDirectories(dir);
    try (var service = Service.builder().numberOfBrokers(3).build()) {
      seed(service.bootstrapServers());
      Platform.startup(() -> {});
      var stageRef = new AtomicReference<Stage>();
      onFx(
          () -> {
            var stage = new Stage();
            new Main.App().start(stage);
            stage.setWidth(1440);
            stage.setHeight(900);
            stageRef.set(stage);
            return null;
          });
      sleep(2000);
      var scene = stageRef.get().getScene();
      snapshot(scene, dir, "00-start");

      // connect to the cluster
      onFx(
          () -> {
            var field =
                scene.getRoot().lookupAll(".text-field").stream()
                    .filter(
                        n ->
                            n instanceof TextField t
                                && t.getPromptText() != null
                                && t.getPromptText().startsWith("host:port of brokers"))
                    .map(n -> (TextField) n)
                    .findFirst()
                    .orElseThrow();
            field.setText(service.bootstrapServers());
            scene.getRoot().lookupAll(".button").stream()
                .filter(n -> n instanceof Button b && "CONNECT".equals(b.getText()))
                .map(n -> (Button) n)
                .findFirst()
                .orElseThrow()
                .fire();
            return null;
          });
      sleep(5000);
      snapshot(scene, dir, "01-connected");

      var items =
          onFx(
              () -> {
                var result = new ArrayList<ToggleButton>();
                scene
                    .getRoot()
                    .lookupAll(".toggle-button")
                    .forEach(
                        n -> {
                          if (n instanceof ToggleButton t
                              && t.getParent() != null
                              && t.getParent().getStyleClass().contains("sidebar")) result.add(t);
                        });
                return result;
              });
      var index = 2;
      for (var item : items) {
        var name = onFx(item::getText);
        onFx(
            () -> {
              item.fire();
              return null;
            });
        sleep(3500);
        Node center = onFx(() -> ((BorderPane) scene.getRoot()).getCenter());
        if (center instanceof TabPane tabPane) {
          var tabs = onFx(() -> List.copyOf(tabPane.getTabs()));
          for (var tab : tabs) {
            onFx(
                () -> {
                  tabPane.getSelectionModel().select(tab);
                  return null;
                });
            sleep(tab.getText().equals("metrics") ? 1500 : 3500);
            snapshot(
                scene,
                dir,
                String.format("%02d-%s-%s", index++, name, tab.getText().replace(' ', '-')));
          }
        } else snapshot(scene, dir, String.format("%02d-%s", index++, name));
      }
      onFx(
          () -> {
            stageRef.get().close();
            return null;
          });
    }
  }
}
