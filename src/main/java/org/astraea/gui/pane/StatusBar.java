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
package org.astraea.gui.pane;

import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.CancellationException;
import javafx.application.Platform;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.control.Button;
import javafx.scene.control.Label;
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import org.astraea.gui.Format;
import org.astraea.gui.Ui;
import org.kordamp.ikonli.feather.Feather;
import org.kordamp.ikonli.javafx.FontIcon;

/**
 * Show the latest messages of the page by a banner. It is hidden if there is no message. All
 * messages are also sent to the history of main window.
 */
final class StatusBar {

  private static final String ERROR_STYLE = "banner-error";
  private static final String SUCCESS_STYLE = "banner-success";

  private final FontIcon icon = new FontIcon(Feather.INFO);
  private final Label label = new Label();
  private final Button retry = new Button("retry");
  private final Button copy = new Button("copy details");
  private final Button close = new Button();
  private final HBox box = new HBox(10);

  // true if the messages are the results of an action, so users must notice them
  private volatile boolean important = false;
  private volatile String details = "";

  StatusBar() {
    label.setWrapText(true);
    label.setMaxWidth(Double.MAX_VALUE);
    HBox.setHgrow(label, Priority.ALWAYS);
    retry.getStyleClass().addAll("flat", "small");
    copy.getStyleClass().addAll("flat", "small");
    copy.setOnAction(
        ignored -> {
          var content = new ClipboardContent();
          content.putString(details);
          Clipboard.getSystemClipboard().setContent(content);
        });
    close.setGraphic(new FontIcon(Feather.X));
    close.getStyleClass().addAll("flat", "button-icon", "small");
    close.setOnAction(ignored -> cleanup());
    box.getChildren().setAll(icon, label, retry, copy, close);
    box.setAlignment(Pos.CENTER_LEFT);
    box.getStyleClass().add("banner");
    show("", "", null, "");
  }

  Node node() {
    return box;
  }

  /**
   * @param important true if the following messages are the results of an action. They are shown by
   *     the notifications also.
   */
  void important(boolean important) {
    this.important = important;
  }

  void cleanup() {
    show("", "", null, "");
  }

  /** add the message to the top */
  void append(String message) {
    if (message == null || message.isBlank()) return;
    var success = success(message);
    if (important && success) Ui.notifier().success(message);
    else Ui.notifier().info(message);
    run(
        () -> {
          var previous = box.getStyleClass().contains(ERROR_STYLE) ? "" : label.getText();
          show(
              format(message) + (previous.isEmpty() ? "" : "\n" + previous),
              success || box.getStyleClass().contains(SUCCESS_STYLE) ? SUCCESS_STYLE : "",
              null,
              "");
        });
  }

  /** show the message which is not an error. For example, the invalid input. */
  void text(String message) {
    if (message == null || message.isBlank()) cleanup();
    else show(format(message), "", null, "");
  }

  /**
   * @param e the error to show. null and the cancellation are ignored
   * @param retry the action to run again. null hides the button
   */
  void error(Throwable e, Runnable retry) {
    if (e == null) return;
    var cause = Format.unwrap(e);
    // the action stopped by users is not an error
    if (cause instanceof CancellationException) return;
    var message = Format.message(cause);
    // the details of unexpected error are useful for debugging
    var expected = Format.expected(cause);
    if (important) Ui.notifier().error(message, expected ? null : cause);
    else Ui.notifier().record(message, expected ? null : cause);
    show(format(message), ERROR_STYLE, retry, expected ? "" : Format.stackTrace(cause));
  }

  private void show(String text, String style, Runnable retryAction, String details) {
    run(
        () -> {
          this.details = details;
          box.getStyleClass().removeAll(ERROR_STYLE, SUCCESS_STYLE);
          if (!style.isEmpty()) box.getStyleClass().add(style);
          icon.setIconCode(
              style.equals(ERROR_STYLE)
                  ? Feather.ALERT_TRIANGLE
                  : style.equals(SUCCESS_STYLE) ? Feather.CHECK_CIRCLE : Feather.INFO);
          label.setText(text);
          retry.setOnAction(
              ignored -> {
                if (retryAction != null) retryAction.run();
              });
          visible(retry, retryAction != null);
          visible(copy, !details.isEmpty());
          visible(box, !text.isEmpty());
        });
  }

  private static void visible(Node node, boolean visible) {
    node.setVisible(visible);
    node.setManaged(visible);
  }

  private static boolean success(String message) {
    var lower = message.toLowerCase();
    return lower.startsWith("succeed")
        || lower.startsWith("complete")
        || lower.startsWith("updated");
  }

  private static String format(String message) {
    return "[" + LocalTime.now().truncatedTo(ChronoUnit.SECONDS) + "] " + message;
  }

  private static void run(Runnable runnable) {
    if (Platform.isFxApplicationThread()) runnable.run();
    else Platform.runLater(runnable);
  }
}
