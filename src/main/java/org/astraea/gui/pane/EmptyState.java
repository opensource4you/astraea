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

import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.control.Button;
import javafx.scene.control.Label;
import javafx.scene.layout.VBox;
import org.kordamp.ikonli.Ikon;
import org.kordamp.ikonli.javafx.FontIcon;

/** The content shown when there is nothing to show. It tells users why, and what to do next. */
public final class EmptyState {

  /**
   * @param icon shown above the title
   * @param title the short reason
   * @param message the detail. It could be empty
   * @param action the name of button. null hides the button
   * @param onAction called when users click the button
   */
  public static Node of(Ikon icon, String title, String message, String action, Runnable onAction) {
    var graphic = new FontIcon(icon);
    graphic.getStyleClass().add("empty-icon");
    var titleLabel = new Label(title);
    titleLabel.getStyleClass().add("empty-title");
    var box = new VBox(10, graphic, titleLabel);
    if (message != null && !message.isBlank()) {
      var messageLabel = new Label(message);
      messageLabel.setWrapText(true);
      messageLabel.setMaxWidth(460);
      messageLabel.getStyleClass().add("empty-message");
      box.getChildren().add(messageLabel);
    }
    if (action != null && onAction != null) {
      var button = new Button(action);
      button.getStyleClass().add("accent");
      button.setOnAction(ignored -> onAction.run());
      box.getChildren().add(button);
    }
    box.setAlignment(Pos.CENTER);
    box.getStyleClass().add("empty-state");
    return box;
  }

  private EmptyState() {}
}
