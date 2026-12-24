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
import java.util.function.Function;
import javafx.application.Platform;
import javafx.scene.Node;
import javafx.scene.control.TextField;
import javafx.scene.control.TextInputControl;

public interface EditableText {

  static Builder multiline() {
    return new Builder(new javafx.scene.control.TextArea());
  }

  static Builder singleLine() {
    return new Builder(new TextField());
  }

  class Builder {
    private final TextInputControl field;

    private boolean acceptEmpty = true;

    private Function<String, String> validator = ignored -> null;

    private Builder(TextInputControl field) {
      this.field = field;
    }

    public Builder onlyNumber() {
      field
          .textProperty()
          .addListener(
              (observable, oldValue, newValue) -> {
                if (newValue != null && !newValue.matches("\\d*")) {
                  field.setText(newValue.replaceAll("\\D", ""));
                }
              });
      return this;
    }

    public Builder defaultValue(String defaultValue) {
      if (defaultValue != null) field.setText(defaultValue);
      return this;
    }

    public Builder disable() {
      field.setDisable(true);
      return this;
    }

    /**
     * @param hint shown when the field is empty. It tells users what to type and what happens if
     *     the field is empty.
     */
    public Builder hint(String hint) {
      field.setPromptText(hint);
      return this;
    }

    public Builder disallowEmpty() {
      acceptEmpty = false;
      return this;
    }

    /**
     * @param validator check the non-empty text. It returns the description of error, or null if
     *     the text is valid.
     */
    public Builder validator(Function<String, String> validator) {
      this.validator = validator;
      return this;
    }

    public EditableText build() {
      return new EditableText() {

        @Override
        public Node node() {
          return field;
        }

        @Override
        public void text(String text) {
          if (Platform.isFxApplicationThread()) field.setText(text);
          else Platform.runLater(() -> field.setText(text));
        }

        @Override
        public Optional<String> error() {
          var text = text();
          if (text.isEmpty()) return acceptEmpty ? Optional.empty() : Optional.of("required");
          try {
            return Optional.ofNullable(validator.apply(text.get()));
          } catch (RuntimeException e) {
            return Optional.of(e.getMessage() == null ? "invalid value" : e.getMessage());
          }
        }

        @Override
        public Optional<String> text() {
          return Optional.ofNullable(field.getText()).filter(s -> !s.isBlank());
        }

        @Override
        public void onSubmit(Runnable action) {
          // the ENTER of multiline text is used to add a new line
          if (field instanceof TextField single) single.setOnAction(ignored -> action.run());
        }

        @Override
        public void onChange(Runnable action) {
          field.textProperty().addListener((o, previous, now) -> action.run());
        }

        @Override
        public void invalid(boolean invalid) {
          field.getStyleClass().remove("field-error");
          if (invalid) field.getStyleClass().add("field-error");
        }

        @Override
        public void disable() {
          if (Platform.isFxApplicationThread()) field.setDisable(true);
          else Platform.runLater(() -> field.setDisable(true));
        }

        @Override
        public void enable() {
          if (Platform.isFxApplicationThread()) field.setDisable(false);
          else Platform.runLater(() -> field.setDisable(false));
        }
      };
    }
  }

  Node node();

  void text(String text);

  /**
   * @return true if the current value is valid. Otherwise, return false
   */
  default boolean valid() {
    return error().isEmpty();
  }

  /**
   * @return the reason why the current value is invalid, or empty if it is valid
   */
  Optional<String> error();

  Optional<String> text();

  /**
   * @param action called when users press ENTER on the single-line text
   */
  void onSubmit(Runnable action);

  /**
   * @param action called when the text is changed
   */
  void onChange(Runnable action);

  /** mark the field as invalid (or valid) */
  void invalid(boolean invalid);

  void disable();

  void enable();

  default void cleanup() {
    text("");
  }
}
