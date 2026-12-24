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
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.astraea.common.function.Bi3Function;
import org.astraea.gui.Logger;
import org.astraea.gui.text.TextInput;

public class SecondPart {

  public static Builder builder() {
    return new Builder();
  }

  private final List<TextInput> textInputs;

  private final String buttonName;
  private final Bi3Function<List<Map<String, Object>>, Argument, Logger, CompletionStage<Void>>
      action;

  private final boolean confirmation;
  private final Set<String> editableKeys;
  private final boolean danger;
  private final boolean global;

  private SecondPart(
      List<TextInput> textInputs,
      String buttonName,
      Bi3Function<List<Map<String, Object>>, Argument, Logger, CompletionStage<Void>> action,
      boolean confirmation,
      Set<String> editableKeys,
      boolean danger,
      boolean global) {
    this.danger = danger;
    this.global = global;
    this.confirmation = confirmation;
    this.editableKeys = editableKeys;
    this.textInputs = textInputs;
    this.buttonName = buttonName;
    this.action = action;
  }

  public List<TextInput> textInputs() {
    return textInputs;
  }

  /**
   * @return true if the page must ask users before running the action. False means the action asks
   *     users by itself.
   */
  public boolean confirmation() {
    return confirmation;
  }

  /**
   * @return the columns which can be altered by users. If it is not empty, users alter a value by
   *     choosing the cell of table instead of typing the name of column.
   */
  public Set<String> editableKeys() {
    return editableKeys;
  }

  public String buttonName() {
    return buttonName;
  }

  /**
   * @return true if the action destroys the rows. The button gets the color of danger, and users
   *     have to type a word to confirm the action.
   */
  public boolean danger() {
    return danger;
  }

  /**
   * @return true if the action is not related to the rows, so the button does not show the number
   *     of rows
   */
  public boolean global() {
    return global;
  }

  public Bi3Function<List<Map<String, Object>>, Argument, Logger, CompletionStage<Void>> action() {
    return action;
  }

  public static class Builder {
    private List<TextInput> textInputs = List.of();

    private String buttonName = "EXECUTE";
    private Bi3Function<List<Map<String, Object>>, Argument, Logger, CompletionStage<Void>> action =
        (x, y, z) -> CompletableFuture.completedFuture(null);

    private boolean confirmation = true;
    private Set<String> editableKeys = Set.of();
    private boolean danger = false;
    private boolean global = false;

    /** the action destroys the rows, so users have to type a word to confirm it. */
    public Builder danger() {
      this.danger = true;
      return this;
    }

    /** the action is not related to the rows. */
    public Builder global() {
      this.global = true;
      return this;
    }

    /**
     * users alter the value by choosing the cell of table. The action gets the chosen column and
     * the new value. The empty value is passed as an empty-value key.
     */
    public Builder editableKeys(Set<String> editableKeys) {
      this.editableKeys = Set.copyOf(editableKeys);
      return this;
    }

    private Builder() {}

    /** the action asks users by itself, so the page does not show the confirmation. */
    public Builder selfConfirmed() {
      this.confirmation = false;
      return this;
    }

    public Builder textInputs(List<TextInput> textInputs) {
      this.textInputs = textInputs;
      return this;
    }

    public Builder buttonName(String buttonName) {
      this.buttonName = buttonName;
      return this;
    }

    public Builder action(
        Bi3Function<List<Map<String, Object>>, Argument, Logger, CompletionStage<Void>> action) {
      this.action = action;
      return this;
    }

    public SecondPart build() {
      return new SecondPart(
          textInputs, buttonName, action, confirmation, editableKeys, danger, global);
    }
  }
}
