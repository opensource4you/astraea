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
package org.astraea.gui.text;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import javafx.application.Platform;
import javafx.collections.FXCollections;
import javafx.scene.Node;
import javafx.scene.control.ComboBox;
import javafx.scene.control.Label;
import javafx.scene.layout.VBox;

/** A field of form. It has a name, a value typed by users, and the message of invalid value. */
public interface TextInput {

  static TextInput required(String key, EditableText text) {
    var label = new Label(key + " *");
    label.getStyleClass().add("required-label");
    return of(label, () -> key, text, true);
  }

  /**
   * @param selected the default name of field
   * @param keys the names which can be chosen by users
   */
  static TextInput of(String selected, Set<String> keys, EditableText text) {
    var box = new ComboBox<>(FXCollections.observableArrayList(keys.stream().sorted().toList()));
    box.getSelectionModel().selectFirst();
    box.setValue(selected);
    box.setMaxWidth(260);
    var current = new AtomicReference<>(box.getValue());
    box.valueProperty().addListener((o, previous, now) -> current.set(now));
    return of(box, current::get, text, false);
  }

  static TextInput of(String key, EditableText text) {
    return of(new Label(key), () -> key, text, false);
  }

  private static TextInput of(
      Node keyNode, Supplier<String> key, EditableText text, boolean required) {
    var error = new Label();
    error.getStyleClass().add("field-message");
    error.setWrapText(true);
    error.setVisible(false);
    error.setManaged(false);
    var valueNode = new VBox(2, text.node(), error);
    Runnable clear =
        () -> {
          text.invalid(false);
          error.setVisible(false);
          error.setManaged(false);
        };
    // the message is removed when users fix the value
    text.onChange(clear);
    return new TextInput() {
      @Override
      public void disable() {
        run(
            () -> {
              keyNode.setDisable(true);
              valueNode.setDisable(true);
            });
      }

      @Override
      public void enable() {
        run(
            () -> {
              keyNode.setDisable(false);
              valueNode.setDisable(false);
            });
      }

      @Override
      public boolean required() {
        return required;
      }

      @Override
      public String key() {
        return key.get();
      }

      @Override
      public Optional<String> value() {
        return text.text();
      }

      @Override
      public void value(String value) {
        text.text(value == null ? "" : value);
      }

      @Override
      public Optional<String> error() {
        if (valueNode.isDisabled()) return Optional.empty();
        if (required && text.text().isEmpty()) return Optional.of("required");
        return text.error();
      }

      @Override
      public void error(String message) {
        run(
            () -> {
              if (message == null) {
                clear.run();
                return;
              }
              text.invalid(true);
              error.setText(message);
              error.setVisible(true);
              error.setManaged(true);
            });
      }

      @Override
      public void onSubmit(Runnable action) {
        text.onSubmit(action);
      }

      @Override
      public Node keyNode() {
        return keyNode;
      }

      @Override
      public Node valueNode() {
        return valueNode;
      }
    };
  }

  private static void run(Runnable runnable) {
    if (Platform.isFxApplicationThread()) runnable.run();
    else Platform.runLater(runnable);
  }

  void disable();

  void enable();

  boolean required();

  String key();

  Optional<String> value();

  /** replace the value typed by users */
  void value(String value);

  /**
   * @return the reason why the current value is invalid, or empty if it is valid
   */
  Optional<String> error();

  /**
   * @param message shown under the field. null removes the message
   */
  void error(String message);

  /**
   * @param action called when users press ENTER on the field
   */
  void onSubmit(Runnable action);

  Node keyNode();

  Node valueNode();
}
