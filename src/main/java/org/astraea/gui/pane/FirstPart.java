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

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.astraea.gui.Logger;
import org.astraea.gui.button.SelectBox;
import org.astraea.gui.text.TextInput;

public class FirstPart {

  public static Builder builder() {
    return new Builder();
  }

  private final Optional<SelectBox> selectBox;
  private final List<TextInput> textInputs;
  private final String clickName;
  private final BiFunction<
          Argument, Logger, CompletionStage<Map<String, List<Map<String, Object>>>>>
      tableRefresher;
  private final BiFunction<Argument, Logger, CompletionStage<Map<String, String>>> tipRefresher;
  private final Optional<Function<Argument, String>> confirmation;
  private final boolean cancellable;
  private final boolean danger;
  private final String description;
  private final String emptyTitle;
  private final String emptyMessage;
  private final Map<String, String> quickFilters;

  private FirstPart(
      Optional<SelectBox> selectBox,
      List<TextInput> textInputs,
      String clickName,
      BiFunction<Argument, Logger, CompletionStage<Map<String, List<Map<String, Object>>>>>
          tableRefresher,
      BiFunction<Argument, Logger, CompletionStage<Map<String, String>>> tipRefresher,
      Optional<Function<Argument, String>> confirmation,
      boolean cancellable,
      boolean danger,
      String description,
      String emptyTitle,
      String emptyMessage,
      Map<String, String> quickFilters) {
    this.confirmation = confirmation;
    this.cancellable = cancellable;
    this.danger = danger;
    this.description = description;
    this.emptyTitle = emptyTitle;
    this.emptyMessage = emptyMessage;
    this.quickFilters = quickFilters;
    this.selectBox = selectBox;
    this.textInputs = textInputs;
    this.clickName = clickName;
    this.tableRefresher = tableRefresher;
    this.tipRefresher = tipRefresher;
  }

  public Optional<SelectBox> selectBox() {
    return selectBox;
  }

  public List<TextInput> textInputs() {
    return textInputs;
  }

  public String clickName() {
    return clickName;
  }

  public BiFunction<Argument, Logger, CompletionStage<Map<String, List<Map<String, Object>>>>>
      tableRefresher() {
    return tableRefresher;
  }

  public BiFunction<Argument, Logger, CompletionStage<Map<String, String>>> tipRefresher() {
    return tipRefresher;
  }

  /**
   * @return the function to generate the question shown to users before running the action. The
   *     action is not executed if users reject it.
   */
  public Optional<Function<Argument, String>> confirmation() {
    return confirmation;
  }

  /**
   * @return true if users can stop the running action. The action must stop when the returned stage
   *     is cancelled.
   */
  public boolean cancellable() {
    return cancellable;
  }

  /**
   * @return true if the action destroys something, so the button gets the color of danger
   */
  public boolean danger() {
    return danger;
  }

  /**
   * @return the explanation shown above the form. It could be empty
   */
  public String description() {
    return description;
  }

  /**
   * @return the title shown when there is no data
   */
  public String emptyTitle() {
    return emptyTitle;
  }

  /**
   * @return the message shown when there is no data. It tells users what to do next
   */
  public String emptyMessage() {
    return emptyMessage;
  }

  /**
   * @return the name of button and the query applied when the button is selected
   */
  public Map<String, String> quickFilters() {
    return quickFilters;
  }

  public static class Builder {
    private Builder() {}

    private Optional<SelectBox> selectBox = Optional.empty();
    private List<TextInput> textInputs = List.of();
    private String clickName = "click";
    private BiFunction<Argument, Logger, CompletionStage<Map<String, List<Map<String, Object>>>>>
        tablesRefresher = (i, y) -> CompletableFuture.completedFuture(Map.of());
    private BiFunction<Argument, Logger, CompletionStage<Map<String, String>>> tipRefresher =
        (i, y) -> CompletableFuture.completedFuture(Map.of());
    private Optional<Function<Argument, String>> confirmation = Optional.empty();
    private boolean cancellable = false;
    private boolean danger = false;
    private String description = "";
    private String emptyTitle = "Nothing to show";
    private String emptyMessage = "";
    private Map<String, String> quickFilters = Map.of();

    public Builder danger() {
      this.danger = true;
      return this;
    }

    public Builder description(String description) {
      this.description = description;
      return this;
    }

    public Builder empty(String title, String message) {
      this.emptyTitle = title;
      this.emptyMessage = message;
      return this;
    }

    /**
     * @param quickFilters the name of button and the query applied when the button is selected. The
     *     order of map is the order of buttons
     */
    public Builder quickFilters(Map<String, String> quickFilters) {
      this.quickFilters = quickFilters;
      return this;
    }

    public Builder confirmation(Function<Argument, String> confirmation) {
      this.confirmation = Optional.of(confirmation);
      return this;
    }

    public Builder cancellable() {
      this.cancellable = true;
      return this;
    }

    public Builder selectBox(SelectBox selectBox) {
      this.selectBox = Optional.of(selectBox);
      return this;
    }

    public Builder textInputs(List<TextInput> textInputs) {
      this.textInputs = textInputs;
      return this;
    }

    public Builder clickName(String clickName) {
      this.clickName = clickName;
      return this;
    }

    public Builder tableRefresher(
        BiFunction<Argument, Logger, CompletionStage<List<Map<String, Object>>>> tableRefresher) {
      return tablesRefresher(
          (argument, logger) -> {
            var source = tableRefresher.apply(argument, logger).toCompletableFuture();
            var result =
                source.<Map<String, List<Map<String, Object>>>>thenApply(
                    r -> r.isEmpty() ? Map.of() : Map.of("basic", r));
            // cancelling the result must stop the source, since the source is the running action
            result.whenComplete(
                (r, e) -> {
                  if (result.isCancelled()) source.cancel(false);
                });
            return result;
          });
    }

    public Builder tablesRefresher(
        BiFunction<Argument, Logger, CompletionStage<Map<String, List<Map<String, Object>>>>>
            tablesRefresher) {
      this.tablesRefresher = tablesRefresher;
      return this;
    }

    public Builder tipRefresher(
        BiFunction<Argument, Logger, CompletionStage<Map<String, String>>> tipRefresher) {
      this.tipRefresher = tipRefresher;
      return this;
    }

    public FirstPart build() {
      return new FirstPart(
          selectBox,
          textInputs,
          clickName,
          tablesRefresher,
          tipRefresher,
          confirmation,
          cancellable,
          danger,
          description,
          emptyTitle,
          emptyMessage,
          quickFilters);
    }
  }
}
