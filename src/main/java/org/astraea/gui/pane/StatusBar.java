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
import java.util.concurrent.CompletionException;
import javafx.application.Platform;
import javafx.scene.Node;
import javafx.scene.control.Label;

/** Show the latest messages under the page. It is hidden if there is no message. */
final class StatusBar {

  private static final String ERROR_STYLE = "status-error";

  private final Label label = new Label();

  StatusBar() {
    label.getStyleClass().add("status-bar");
    label.setWrapText(true);
    label.setMaxWidth(Double.MAX_VALUE);
    update("", false);
  }

  Node node() {
    return label;
  }

  void cleanup() {
    update("", false);
  }

  /** add the message to the top */
  void append(String message) {
    if (message == null) return;
    run(() -> set(format(message) + (label.getText().isEmpty() ? "" : "\n" + label.getText())));
  }

  void text(String message) {
    update(message == null || message.isEmpty() ? "" : format(message), false);
  }

  void error(Throwable e) {
    if (e == null) return;
    if (e instanceof CompletionException && e.getCause() != null) {
      error(e.getCause());
      return;
    }
    // the illegal argument is an expected error, so the message is enough
    var expected = e instanceof IllegalArgumentException && e.getMessage() != null;
    // the details of unexpected error are useful for debugging
    if (!expected) e.printStackTrace();
    update(format(expected ? e.getMessage() : e.toString()), true);
  }

  private void update(String text, boolean error) {
    run(
        () -> {
          label.getStyleClass().remove(ERROR_STYLE);
          if (error) label.getStyleClass().add(ERROR_STYLE);
          set(text);
        });
  }

  private void set(String text) {
    label.setText(text);
    label.setVisible(!text.isEmpty());
    label.setManaged(!text.isEmpty());
  }

  private static String format(String message) {
    return "[" + LocalTime.now().truncatedTo(ChronoUnit.SECONDS) + "] " + message;
  }

  private static void run(Runnable runnable) {
    if (Platform.isFxApplicationThread()) runnable.run();
    else Platform.runLater(runnable);
  }
}
