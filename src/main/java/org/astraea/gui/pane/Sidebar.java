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

import java.util.Map;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.Parent;
import javafx.scene.control.Label;
import javafx.scene.control.ToggleButton;
import javafx.scene.control.ToggleGroup;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.VBox;
import org.kordamp.ikonli.Ikon;
import org.kordamp.ikonli.feather.Feather;
import org.kordamp.ikonli.javafx.FontIcon;

/** The main navigation. The items are listed on the left side, and the selected one is shown. */
public final class Sidebar {

  /** the icons of known items. The item without icon shows the text only. */
  private static final Map<String, Ikon> ICONS =
      Map.ofEntries(
          Map.entry("cluster", Feather.SHARE_2),
          Map.entry("broker", Feather.SERVER),
          Map.entry("quorum", Feather.USERS),
          Map.entry("feature", Feather.FLAG),
          Map.entry("topic", Feather.LAYERS),
          Map.entry("data", Feather.DATABASE),
          Map.entry("client", Feather.MONITOR),
          Map.entry("connector", Feather.LINK),
          Map.entry("quota", Feather.SLIDERS),
          Map.entry("health", Feather.ACTIVITY),
          Map.entry("about", Feather.INFO));

  public static Parent of(String title, Map<String, ? extends Node> nodes) {
    if (nodes.isEmpty()) throw new IllegalArgumentException("empty node!!!");
    var root = new BorderPane();
    var titleLabel = new Label(title);
    titleLabel.getStyleClass().add("sidebar-title");
    var sidebar = new VBox(titleLabel);
    sidebar.getStyleClass().add("sidebar");
    var group = new ToggleGroup();
    nodes.forEach(
        (name, node) -> {
          var item = new ToggleButton(name);
          item.setToggleGroup(group);
          item.setMaxWidth(Double.MAX_VALUE);
          item.setAlignment(Pos.CENTER_LEFT);
          var icon = ICONS.get(name);
          if (icon != null) {
            item.setGraphic(new FontIcon(icon));
            item.setGraphicTextGap(12);
          }
          item.setOnAction(
              ignored -> {
                // clicking the selected item must not unselect it
                item.setSelected(true);
                root.setCenter(node);
                Shown.fire(node);
              });
          sidebar.getChildren().add(item);
        });
    // show the first item
    ((ToggleButton) sidebar.getChildren().get(1)).fire();
    root.setLeft(sidebar);
    return root;
  }

  private Sidebar() {}
}
