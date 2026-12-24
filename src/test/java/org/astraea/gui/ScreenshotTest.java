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
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;
import javafx.application.Platform;
import javafx.event.Event;
import javafx.scene.Node;
import javafx.scene.Scene;
import javafx.scene.control.ButtonBase;
import javafx.scene.control.Label;
import javafx.scene.control.TableView;
import javafx.scene.control.TextField;
import javafx.scene.control.ToggleButton;
import javafx.scene.input.KeyCode;
import javafx.scene.input.KeyEvent;
import javafx.scene.layout.BorderPane;
import javafx.stage.Stage;
import javax.imageio.ImageIO;
import org.astraea.common.admin.Admin;
import org.astraea.common.consumer.Consumer;
import org.astraea.common.consumer.ConsumerConfigs;
import org.astraea.common.producer.Producer;
import org.astraea.common.producer.Record;
import org.astraea.gui.pane.Hooks;
import org.astraea.it.Service;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * Start the real application, connect to a cluster, walk through all pages, and save the
 * screenshots. It fails if any page can't show its data, so it is also the smoke test of GUI. It
 * needs a display (xvfb is fine), so it runs only when the folder of screenshots is defined:
 *
 * <pre>xvfb-run -a ./gradlew test --tests ScreenshotTest -Pscreenshots=build/screenshots</pre>
 */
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

  private static void runFx(Runnable runnable) throws Exception {
    onFx(
        () -> {
          runnable.run();
          return null;
        });
  }

  private static void sleep(long ms) throws InterruptedException {
    TimeUnit.MILLISECONDS.sleep(ms);
  }

  /**
   * @return true if the node is displayed by the window
   */
  private static boolean displayed(Node node) {
    if (node.getScene() == null) return false;
    for (var current = node; current != null; current = current.getParent())
      if (!current.isVisible()) return false;
    return true;
  }

  private static <T extends Node> List<T> find(
      Scene scene, String selector, Class<T> type, Predicate<T> filter) {
    var result = new ArrayList<T>();
    for (var node : scene.getRoot().lookupAll(selector))
      if (type.isInstance(node) && displayed(node) && filter.test(type.cast(node)))
        result.add(type.cast(node));
    return result;
  }

  /** wait for the requests of page. */
  private static void settle(Scene scene) throws Exception {
    sleep(600);
    for (var count = 0; count < 100; count++) {
      if (onFx(() -> find(scene, ".loading-bar", Node.class, n -> true).isEmpty())) break;
      sleep(200);
    }
    // the layout and the animation
    sleep(500);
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

  /**
   * @return the errors shown by the window
   */
  private static List<String> errors(Scene scene) throws Exception {
    return onFx(
        () -> {
          var result = new ArrayList<String>();
          find(scene, ".banner-error", Node.class, n -> true)
              .forEach(
                  banner ->
                      banner.lookupAll(".label").stream()
                          .filter(n -> n instanceof Label)
                          .map(n -> ((Label) n).getText())
                          .filter(text -> text != null && !text.isBlank())
                          .findFirst()
                          .ifPresent(result::add));
          find(scene, ".empty-title", Label.class, l -> "Failed to load".equals(l.getText()))
              .forEach(
                  title ->
                      result.add(
                          title.getParent().lookupAll(".empty-message").stream()
                              .filter(n -> n instanceof Label)
                              .map(n -> ((Label) n).getText())
                              .findFirst()
                              .orElse("failed to load")));
          return result;
        });
  }

  private static void fire(Scene scene, String selector, Predicate<ButtonBase> filter)
      throws Exception {
    runFx(
        () ->
            find(scene, selector, ButtonBase.class, filter).stream()
                .findFirst()
                .orElseThrow(() -> new AssertionError("no button is matched by " + selector))
                .fire());
  }

  private static Predicate<ButtonBase> tip(String text) {
    return button -> button.getTooltip() != null && button.getTooltip().getText().contains(text);
  }

  private static void press(Scene scene, KeyCode code, boolean shift, boolean control, boolean alt)
      throws Exception {
    runFx(
        () ->
            Event.fireEvent(
                scene.getFocusOwner() == null ? scene.getRoot() : scene.getFocusOwner(),
                new KeyEvent(KeyEvent.KEY_PRESSED, "", "", code, shift, control, alt, false)));
    settle(scene);
  }

  private static String title(Scene scene) throws Exception {
    return onFx(
        () ->
            find(scene, ".page-title", Label.class, l -> true).stream()
                .findFirst()
                .map(Label::getText)
                .orElse(""));
  }

  private static boolean shown(Scene scene, String selector) throws Exception {
    return onFx(() -> !find(scene, selector, Node.class, n -> true).isEmpty());
  }

  /** the shortcuts must do what the help says. */
  private static void shortcuts(Scene scene) throws Exception {
    Ui.open("overview");
    settle(scene);
    runFx(() -> scene.getRoot().requestFocus());
    // Ctrl+2 opens the second page
    press(scene, KeyCode.DIGIT2, false, true, false);
    Assertions.assertTrue(title(scene).startsWith("Brokers"), title(scene));
    // Ctrl+Tab and Ctrl+Shift+Tab switch the tabs
    var first = title(scene);
    press(scene, KeyCode.TAB, false, true, false);
    Assertions.assertNotEquals(first, title(scene));
    press(scene, KeyCode.TAB, true, true, false);
    Assertions.assertEquals(first, title(scene));
    // Alt+Left and Alt+Right walk through the history
    runFx(() -> scene.getRoot().requestFocus());
    press(scene, KeyCode.LEFT, false, false, true);
    Assertions.assertTrue(title(scene).startsWith("Overview"), title(scene));
    press(scene, KeyCode.RIGHT, false, false, true);
    Assertions.assertTrue(title(scene).startsWith("Brokers"), title(scene));
    // Ctrl+F moves the focus to the filter
    press(scene, KeyCode.F, false, true, false);
    Assertions.assertTrue(
        onFx(
            () ->
                scene.getFocusOwner() != null
                    && scene.getFocusOwner().getStyleClass().contains("query-field")));
    // Ctrl+B collapses the navigation
    press(scene, KeyCode.B, false, true, false);
    Assertions.assertTrue(shown(scene, ".sidebar.collapsed"));
    press(scene, KeyCode.B, false, true, false);
    Assertions.assertFalse(shown(scene, ".sidebar.collapsed"));
    // Ctrl+K opens the command palette, and Esc closes it
    press(scene, KeyCode.K, false, true, false);
    Assertions.assertTrue(shown(scene, ".palette-layer"));
    press(scene, KeyCode.ESCAPE, false, false, false);
    Assertions.assertFalse(shown(scene, ".palette-layer"));
    // Ctrl+L opens the history of messages
    press(scene, KeyCode.L, false, true, false);
    Assertions.assertTrue(shown(scene, ".log-drawer"));
    press(scene, KeyCode.ESCAPE, false, false, false);
    Assertions.assertFalse(shown(scene, ".log-drawer"));
    // Ctrl+Shift+L switches the theme
    press(scene, KeyCode.L, true, true, false);
    Assertions.assertTrue(shown(scene, ".theme-light"));
    press(scene, KeyCode.L, true, true, false);
    Assertions.assertTrue(shown(scene, ".theme-dark"));
    // Ctrl+Plus and Ctrl+0 change the size of font
    var style = onFx(() -> scene.getRoot().getStyle());
    press(scene, KeyCode.EQUALS, false, true, false);
    Assertions.assertNotEquals(style, onFx(() -> scene.getRoot().getStyle()));
    press(scene, KeyCode.DIGIT0, false, true, false);
    Assertions.assertEquals(style, onFx(() -> scene.getRoot().getStyle()));
    // F5 reloads the page
    press(scene, KeyCode.F5, false, false, false);
    Assertions.assertEquals(List.of(), errors(scene));
  }

  private static String fileName(String text) {
    return text.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]+", "-");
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
    // the preferences of developers must not change the screenshots
    System.setProperty("astraea.home", Files.createTempDirectory("astraea-screenshots").toString());
    var failures = new ArrayList<String>();
    try (var service = Service.builder().numberOfBrokers(3).build()) {
      seed(service.bootstrapServers());
      Platform.startup(() -> {});
      var stageRef = new AtomicReference<Stage>();
      runFx(
          () -> {
            var stage = new Stage();
            new Main.App().start(stage);
            stage.setWidth(1440);
            stage.setHeight(900);
            stageRef.set(stage);
          });
      var scene = stageRef.get().getScene();
      settle(scene);
      snapshot(scene, dir, "00-not-connected");

      // the validation of form
      Ui.open("connection");
      settle(scene);
      Supplier<TextField> bootstrap =
          () ->
              find(
                      scene,
                      ".text-field",
                      TextField.class,
                      t ->
                          t.getPromptText() != null
                              && t.getPromptText().startsWith("host:port of brokers"))
                  .stream()
                  .findFirst()
                  .orElseThrow(() -> new AssertionError("no field of bootstrap servers"));
      runFx(() -> bootstrap.get().setText("localhost"));
      fire(scene, ".button", b -> "CONNECT".equals(b.getText()));
      settle(scene);
      snapshot(scene, dir, "01-connection-invalid");

      // connect to the cluster
      runFx(() -> bootstrap.get().setText(service.bootstrapServers()));
      settle(scene);
      snapshot(scene, dir, "02-connection");
      fire(scene, ".button", b -> "CONNECT".equals(b.getText()));
      sleep(3000);
      settle(scene);
      snapshot(scene, dir, "03-overview");
      errors(scene).forEach(error -> failures.add("overview: " + error));

      // all pages and all tabs
      var items = onFx(() -> find(scene, ".sidebar-item", ToggleButton.class, t -> true));
      Assertions.assertTrue(items.size() >= 10, "pages: " + items.size());
      var index = 4;
      for (var item : items) {
        var page =
            onFx(
                () ->
                    item.lookupAll(".sidebar-text").stream()
                        .filter(n -> n instanceof Label)
                        .map(n -> ((Label) n).getText())
                        .findFirst()
                        .orElse("page"));
        runFx(item::fire);
        settle(scene);
        var center = onFx(() -> ((BorderPane) scene.getRoot().lookup(".shell")).getCenter());
        var tabs = onFx(() -> Hooks.tabs(center));
        var names = tabs.isPresent() ? onFx(() -> tabs.get().names()) : List.<String>of();
        if (names.size() < 2) {
          snapshot(scene, dir, String.format("%02d-%s", index++, fileName(page)));
          for (var error : errors(scene)) failures.add(page + ": " + error);
          continue;
        }
        for (var name : names) {
          runFx(() -> tabs.get().select(name));
          settle(scene);
          snapshot(
              scene, dir, String.format("%02d-%s-%s", index++, fileName(page), fileName(name)));
          for (var error : errors(scene)) failures.add(page + " / " + name + ": " + error);
        }
      }

      shortcuts(scene);

      // the filter typed by users
      Ui.navigator().open("topic", "partitions", "topic=orders && partition<3");
      settle(scene);
      snapshot(scene, dir, "80-filter");

      // the quick filter
      Ui.navigator().open("topic", "replicas", "");
      settle(scene);
      fire(scene, ".chip", b -> "leaders".equals(b.getText()));
      settle(scene);
      snapshot(scene, dir, "81-quick-filter");

      // the details of a row
      Ui.navigator().open("topic", "topics", "topic=orders");
      settle(scene);
      runFx(
          () -> {
            var table =
                find(scene, ".table-view", TableView.class, t -> !t.getItems().isEmpty()).stream()
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("no table has data"));
            table.requestFocus();
            table.getSelectionModel().select(0);
            Event.fireEvent(
                table,
                new KeyEvent(
                    KeyEvent.KEY_PRESSED, "", "", KeyCode.ENTER, false, false, false, false));
          });
      settle(scene);
      snapshot(scene, dir, "82-row-details");
      Ui.navigator().open("topic", "topics", "");
      settle(scene);

      // the record formatted as JSON
      Ui.navigator().open("data", "read", null);
      settle(scene);
      fire(scene, ".button", b -> "READ".equals(b.getText()));
      sleep(4000);
      settle(scene);
      snapshot(scene, dir, "83-read-records");
      for (var error : errors(scene)) failures.add("read records: " + error);

      // the command palette
      fire(scene, ".palette-trigger", b -> true);
      settle(scene);
      snapshot(scene, dir, "84-command-palette");
      runFx(
          () ->
              Event.fireEvent(
                  scene.getFocusOwner() == null ? scene.getRoot() : scene.getFocusOwner(),
                  new KeyEvent(
                      KeyEvent.KEY_PRESSED, "", "", KeyCode.ESCAPE, false, false, false, false)));
      settle(scene);

      // the history of messages
      fire(scene, ".header-button", tip("history of messages"));
      settle(scene);
      snapshot(scene, dir, "85-activity");
      fire(scene, ".header-button", tip("history of messages"));

      // the collapsed navigation
      fire(scene, ".header-button", tip("collapse or expand"));
      Ui.open("broker");
      settle(scene);
      snapshot(scene, dir, "86-collapsed-navigation");
      fire(scene, ".header-button", tip("collapse or expand"));

      // the light theme
      fire(scene, ".header-button", tip("theme"));
      Ui.open("overview");
      settle(scene);
      snapshot(scene, dir, "90-light-overview");
      Ui.navigator().open("topic", "topics", "");
      settle(scene);
      snapshot(scene, dir, "91-light-topics");
      Ui.navigator().open("topic", "create", null);
      settle(scene);
      snapshot(scene, dir, "92-light-create-topic");
      Ui.open("connection");
      settle(scene);
      snapshot(scene, dir, "93-light-connection");

      runFx(() -> stageRef.get().close());
    }
    Assertions.assertEquals(List.of(), failures, "the pages failing to show the data");
  }
}
