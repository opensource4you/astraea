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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javafx.geometry.Side;
import javafx.scene.Node;
import javafx.scene.Parent;
import javafx.scene.control.ToggleButton;
import javafx.scene.control.ToggleGroup;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.StackPane;
import javafx.scene.layout.VBox;

/**
 * The tabs of a page. The names of tabs are listed on the top, and the selected one is shown. The
 * list is hidden if there is only one tab.
 */
public interface Slide<T extends Node> {

  /**
   * @param side unused. The tabs are always on the top. It is kept for the compatibility
   * @param nodes the name of tab and its content
   */
  static <T extends Node> Slide<T> of(Side side, Map<String, T> nodes) {
    if (nodes.isEmpty()) throw new IllegalArgumentException("empty node!!!");
    var bar = new HBox(2);
    bar.getStyleClass().add("subnav");
    var content = new StackPane();
    VBox.setVgrow(content, Priority.ALWAYS);
    var root = new VBox(bar, content);
    root.getStyleClass().add("subnav-page");
    var group = new ToggleGroup();
    var buttons = new LinkedHashMap<String, ToggleButton>();
    var current = new AtomicReference<Map.Entry<String, T>>();
    var listeners = new CopyOnWriteArrayList<Consumer<String>>();

    Consumer<String> select =
        name ->
            nodes.entrySet().stream()
                .filter(e -> e.getKey().equals(name))
                .findFirst()
                .ifPresent(
                    entry -> {
                      var changed = current.get() == null || !current.get().getKey().equals(name);
                      current.set(Map.entry(entry.getKey(), entry.getValue()));
                      buttons.get(name).setSelected(true);
                      content.getChildren().setAll(entry.getValue());
                      // the tab is displayed only if this pane is displayed
                      if (changed && root.getScene() != null) {
                        Hooks.shown(entry.getValue());
                        listeners.forEach(listener -> listener.accept(name));
                      }
                    });

    nodes.forEach(
        (name, node) -> {
          var button = new ToggleButton(name);
          button.setToggleGroup(group);
          button.getStyleClass().add("subnav-item");
          button.setOnAction(
              ignored -> {
                // clicking the selected item must not unselect it
                button.setSelected(true);
                select.accept(name);
              });
          buttons.put(name, button);
          bar.getChildren().add(button);
        });
    if (nodes.size() == 1) {
      bar.setVisible(false);
      bar.setManaged(false);
    }
    // show the first tab
    select.accept(nodes.keySet().iterator().next());

    // the selected tab is displayed when this pane is displayed
    Hooks.register(root, Hooks.SHOWN, (Runnable) () -> Hooks.shown(current.get().getValue()));
    Hooks.register(root, Hooks.ACTIVE, (Supplier<Node>) () -> current.get().getValue());
    Hooks.register(
        root,
        Hooks.TABS,
        new Hooks.Tabs() {
          @Override
          public List<String> names() {
            return List.copyOf(nodes.keySet());
          }

          @Override
          public String selected() {
            return current.get().getKey();
          }

          @Override
          public void select(String name) {
            select.accept(name);
          }

          @Override
          public void listen(Consumer<String> listener) {
            listeners.add(listener);
          }
        });
    return new Slide<>() {

      @Override
      public Parent node() {
        return root;
      }

      @Override
      public Map.Entry<String, T> selected() {
        return current.get();
      }
    };
  }

  Parent node();

  Map.Entry<String, T> selected();
}
