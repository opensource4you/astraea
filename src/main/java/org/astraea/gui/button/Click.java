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
package org.astraea.gui.button;

import javafx.application.Platform;
import javafx.scene.Node;
import org.kordamp.ikonli.feather.Feather;
import org.kordamp.ikonli.javafx.FontIcon;

public interface Click {

  static Click of(String name) {
    var button = new javafx.scene.control.Button(name);
    // the style defined by AtlantaFX
    button.getStyleClass().add("accent");
    // the name of action is never cut
    button.setMinWidth(javafx.scene.layout.Region.USE_PREF_SIZE);
    if (name.equals("REFRESH")) button.setGraphic(new FontIcon(Feather.REFRESH_CW));
    return of(button);
  }

  static Click disabled(String name) {
    var click = of(name);
    click.disable();
    return click;
  }

  private static void run(Runnable runnable) {
    if (Platform.isFxApplicationThread()) runnable.run();
    else Platform.runLater(runnable);
  }

  private static Click of(javafx.scene.control.Button btn) {
    return new Click() {
      @Override
      public String name() {
        return btn.getText();
      }

      @Override
      public void action(Runnable runnable) {
        btn.setOnAction(ignored -> runnable.run());
      }

      @Override
      public Node node() {
        return btn;
      }

      @Override
      public void disable() {
        run(() -> btn.setDisable(true));
      }

      @Override
      public void enable() {
        run(() -> btn.setDisable(false));
      }

      @Override
      public void text(String text) {
        run(() -> btn.setText(text));
      }

      @Override
      public void danger(boolean danger) {
        run(
            () -> {
              btn.getStyleClass().removeAll("accent", "danger");
              btn.getStyleClass().add(danger ? "danger" : "accent");
            });
      }

      @Override
      public void tip(String tip) {
        run(() -> btn.setTooltip(new javafx.scene.control.Tooltip(tip)));
      }
    };
  }

  String name();

  void action(Runnable runnable);

  Node node();

  void disable();

  void enable();

  /** change the text shown on the button */
  void text(String text);

  /**
   * @param danger true if the action destroys something, so the button gets the color of danger
   */
  void danger(boolean danger);

  void tip(String tip);
}
