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
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javafx.geometry.HPos;
import javafx.geometry.VPos;
import javafx.scene.Node;
import javafx.scene.layout.ColumnConstraints;
import javafx.scene.layout.GridPane;
import javafx.scene.layout.Pane;
import javafx.scene.layout.Priority;
import org.astraea.gui.text.TextInput;

interface MultiInput {

  private static Pane gridTextInput(List<TextInput> items) {
    var grid = new GridPane();
    grid.setHgap(16);
    grid.setVgap(10);
    grid.getStyleClass().add("form-grid");
    var keys = new ColumnConstraints();
    keys.setHalignment(HPos.LEFT);
    keys.setMinWidth(GridPane.USE_PREF_SIZE);
    var values = new ColumnConstraints();
    values.setHgrow(Priority.ALWAYS);
    values.setFillWidth(true);
    values.setMaxWidth(560);
    grid.getColumnConstraints().setAll(keys, values);
    for (var i = 0; i != items.size(); ++i) {
      var keyNode = items.get(i).keyNode();
      var valueNode = items.get(i).valueNode();
      GridPane.setValignment(keyNode, VPos.TOP);
      // align the name to the text of field
      GridPane.setMargin(keyNode, new javafx.geometry.Insets(7, 0, 0, 0));
      grid.add(keyNode, 0, i);
      grid.add(valueNode, 1, i);
    }
    return grid;
  }

  static MultiInput of(List<TextInput> textInputs) {
    var box = gridTextInput(textInputs);
    return new MultiInput() {
      @Override
      public void disable() {
        textInputs.forEach(TextInput::disable);
      }

      @Override
      public void enable() {
        textInputs.forEach(TextInput::enable);
      }

      @Override
      public Node node() {
        return box;
      }

      @Override
      public Map<String, Optional<String>> contents() {
        return textInputs.stream().collect(Collectors.toMap(TextInput::key, TextInput::value));
      }

      @Override
      public Set<String> invalidKeys() {
        var errors = new LinkedHashMap<TextInput, String>();
        textInputs.forEach(input -> input.error().ifPresent(error -> errors.put(input, error)));
        // the fields having same name overwrite each other
        textInputs.stream().collect(Collectors.groupingBy(TextInput::key)).values().stream()
            .filter(inputs -> inputs.size() > 1)
            .flatMap(List::stream)
            .forEach(input -> errors.putIfAbsent(input, "the name is duplicate"));
        // show the reason beside the field, so users know what to fix
        textInputs.forEach(input -> input.error(errors.get(input)));
        return errors.keySet().stream().map(TextInput::key).collect(Collectors.toSet());
      }

      @Override
      public void onSubmit(Runnable action) {
        textInputs.forEach(input -> input.onSubmit(action));
      }
    };
  }

  void disable();

  void enable();

  Node node();

  Map<String, Optional<String>> contents();

  /**
   * check all fields, and show the reasons beside the invalid fields.
   *
   * @return the names of invalid fields
   */
  Set<String> invalidKeys();

  /**
   * @param action called when users press ENTER on any single-line field
   */
  void onSubmit(Runnable action);
}
