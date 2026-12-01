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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javafx.animation.PauseTransition;
import javafx.application.Platform;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.control.Alert;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonType;
import javafx.scene.control.ComboBox;
import javafx.scene.control.Dialog;
import javafx.scene.control.Label;
import javafx.scene.control.TextField;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Pane;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.VBox;
import javafx.util.Duration;
import org.astraea.gui.button.Click;
import org.astraea.gui.button.SelectBox;
import org.astraea.gui.table.TableViewer;

/**
 * There are two kinds of pages. <br>
 * 1) query page: the first part only reads data (see {@link #QUERY_NAMES}). The data is loaded
 * automatically when the page is displayed. <br>
 * -----------[toolbar]----------- <br>
 * (optional) select box and inputs <br>
 * query field, and the button to reload <br>
 * 2) form page: the first part changes something, so it runs only when users click the button. <br>
 * -----------[form]----------- <br>
 * (optional) select box <br>
 * (optional) inputs <br>
 * (required) button <br>
 * <br>
 * Both of them have the following parts under the first part: <br>
 * -----------[table]----------- <br>
 * shown when there is data <br>
 * -----------[second part]----------- <br>
 * (optional) inputs and button. shown when there is data. It needs confirmation <br>
 * -----------[status]----------- <br>
 * shown when there is message <br>
 */
public class PaneBuilder {

  /** the first part having those names does not change anything */
  private static final Set<String> QUERY_NAMES = Set.of("REFRESH", "DISPLAY");

  public static PaneBuilder of() {
    return new PaneBuilder(TableViewer.of());
  }

  public static PaneBuilder of(TableViewer tableViewer) {
    return new PaneBuilder(tableViewer);
  }

  private final StatusBar status = new StatusBar();

  private final Pane root = vbox(List.of());

  private final TableViewer tableViewer;

  private Node firstControl;

  private Node tableBlock;

  private Node secondControl;

  private Runnable refresher;

  private boolean queryPage = false;

  private volatile boolean loading = false;

  // the message of action must survive the refresh following the action
  private volatile boolean keepStatus = false;

  private PaneBuilder(TableViewer tableViewer) {
    this.tableViewer = tableViewer;
  }

  public PaneBuilder firstPart(FirstPart part) {
    var click = Click.of(part.clickName());
    var multiInput =
        part.textInputs().isEmpty()
            ? Optional.<MultiInput>empty()
            : Optional.of(MultiInput.of(part.textInputs()));
    var options =
        Stream.of(
                part.selectBox().map(SelectBox::node).stream(),
                multiInput.map(MultiInput::node).stream())
            .flatMap(s -> s)
            .collect(Collectors.toList());
    queryPage = QUERY_NAMES.contains(part.clickName());
    if (queryPage) {
      var toolbar = hbox(List.of());
      tableViewer
          .queryNode()
          .ifPresentOrElse(
              query -> {
                HBox.setHgrow(query, Priority.ALWAYS);
                toolbar.getChildren().add(query);
              },
              () -> {
                // keep the button on the right side
                var spacer = new Region();
                HBox.setHgrow(spacer, Priority.ALWAYS);
                toolbar.getChildren().add(spacer);
              });
      toolbar.getChildren().add(click.node());
      var nodes = new ArrayList<Node>();
      if (!options.isEmpty()) nodes.add(hbox(options));
      nodes.add(toolbar);
      var box = new VBox(10);
      box.getChildren().setAll(nodes);
      firstControl = box;
      tableBlock = tableViewer.node();
    } else {
      var nodes = new ArrayList<>(options);
      nodes.add(click.node());
      var box = new VBox(10);
      box.setAlignment(Pos.TOP_CENTER);
      box.getChildren().setAll(nodes);
      firstControl = box;
      var block = new VBox(10);
      tableViewer.queryNode().ifPresent(block.getChildren()::add);
      block.getChildren().add(tableViewer.node());
      VBox.setVgrow(tableViewer.node(), Priority.ALWAYS);
      tableBlock = block;
    }
    // the table gets all remaining space
    VBox.setVgrow(tableBlock, Priority.ALWAYS);

    // the running action which can be stopped by users
    var running = new AtomicReference<CompletableFuture<?>>();
    Runnable handler =
        () -> {
          if (loading && part.cancellable()) {
            var current = running.get();
            if (current != null) current.cancel(false);
            return;
          }
          var invalidKeys = multiInput.map(MultiInput::invalidKeys).orElse(Set.of());
          if (!invalidKeys.isEmpty()) {
            status.text("please check fields: " + invalidKeys);
            return;
          }

          var argument =
              Argument.of(
                  part.selectBox().map(SelectBox::selectedKeys).orElse(List.of()),
                  multiInput.map(MultiInput::contents).orElse(Map.of()));

          try {
            var question = part.confirmation().map(f -> f.apply(argument));
            if (question.isPresent() && !confirm(part.clickName(), question.get(), "")) return;
          } catch (Exception e) {
            status.error(e);
            return;
          }

          if (!keepStatus) status.cleanup();
          keepStatus = false;
          if (part.cancellable()) click.text("STOP");
          else click.disable();
          loading = true;
          try {
            part.tipRefresher()
                .apply(argument, status::append)
                .whenComplete((tips, e) -> tableViewer.tip(tips));
            var stage = part.tableRefresher().apply(argument, status::append);
            running.set(stage.toCompletableFuture());
            stage.whenComplete(
                (data, e) -> {
                  try {
                    var hasData = data != null && !data.isEmpty();
                    if (hasData) tableViewer.data(data);
                    Platform.runLater(() -> showData(hasData));
                    // tell users the query is done even if there is nothing to show
                    if (e == null && !hasData && queryPage) status.text("no data");
                    // the action stopped by users is not an error
                    if (!(e instanceof CancellationException)) status.error(e);
                  } catch (Exception e2) {
                    status.error(e2);
                  } finally {
                    loading = false;
                    click.text(part.clickName());
                    click.enable();
                  }
                });

          } catch (Exception e) {
            status.error(e);
            loading = false;
            click.text(part.clickName());
            click.enable();
          }
        };

    click.action(handler);
    refresher = handler;
    return this;
  }

  /**
   * users alter a value by choosing the cell, so there is no input under the table. The button is
   * kept for the columns which are not shown by the table.
   */
  private void editorPart(SecondPart secondPart) {
    tableViewer.editor(
        key -> {
          if (secondPart.editableKeys().contains(key)) alter(secondPart, key);
          else status.text("\"" + key + "\" can't be altered");
        });
    var click = Click.of(secondPart.buttonName());
    click.action(() -> alter(secondPart, null));
    var hint = new Label("double-click a row to alter it, or click the button to choose a config");
    hint.getStyleClass().add("total-label");
    var box = hbox(List.of(click.node(), hint));
    box.setAlignment(Pos.CENTER_LEFT);
    secondControl = box;
  }

  /**
   * ask the new value and then run the action.
   *
   * @param key to alter. null means users choose the key by dialog
   */
  private void alter(SecondPart secondPart, String key) {
    var items = tableViewer.filteredData();
    if (items.isEmpty()) {
      status.text("there is no row to alter");
      return;
    }
    var keys = new ComboBox<String>();
    keys.getItems().addAll(secondPart.editableKeys().stream().sorted().toList());
    if (key == null) keys.getSelectionModel().selectFirst();
    else keys.getSelectionModel().select(key);
    keys.setDisable(key != null);
    keys.setMaxWidth(Double.MAX_VALUE);
    var value = new TextField();
    // show the current value if all rows have the same value
    Runnable current =
        () -> {
          var values =
              items.stream()
                  .map(item -> item.get(keys.getValue()))
                  .map(v -> v == null ? "" : v.toString())
                  .distinct()
                  .toList();
          value.setText(values.size() == 1 ? values.get(0) : "");
        };
    current.run();
    keys.valueProperty().addListener((o, previous, now) -> current.run());
    var limit = 10;
    var targets =
        items.stream()
            .limit(limit)
            .map(
                item ->
                    item.entrySet().stream()
                        .findFirst()
                        .map(entry -> entry.getKey() + "=" + entry.getValue())
                        .orElse(""))
            .collect(Collectors.joining(", "));
    var target =
        new Label(
            "applied to "
                + items.size()
                + (items.size() == 1 ? " row: " : " rows: ")
                + targets
                + (items.size() > limit ? " ..." : ""));
    target.setWrapText(true);
    var note = new Label("the empty value restores the default");
    note.getStyleClass().add("total-label");
    var content = new VBox(10, keys, value, target, note);
    content.setPrefWidth(460);
    var dialog = new Dialog<ButtonType>();
    dialog.initOwner(root.getScene().getWindow());
    dialog.setTitle(secondPart.buttonName());
    dialog.setHeaderText(key == null ? "choose the config to alter" : "alter " + key);
    dialog.getDialogPane().setContent(content);
    dialog.getDialogPane().getButtonTypes().addAll(ButtonType.OK, ButtonType.CANCEL);
    Platform.runLater(value::requestFocus);
    if (dialog.showAndWait().filter(button -> button == ButtonType.OK).isEmpty()) return;
    var chosen = keys.getValue();
    if (chosen == null) return;
    var text = value.getText() == null ? "" : value.getText().trim();
    var input =
        Argument.of(
            List.of(),
            Map.of(chosen, text.isEmpty() ? Optional.<String>empty() : Optional.of(text)));
    status.cleanup();
    try {
      secondPart
          .action()
          .apply(items, input, status::append)
          .whenComplete(
              (data, e) -> {
                status.error(e);
                // show the new value. The cluster applies the change asynchronously, so the
                // refresh waits for a while
                if (e == null && refresher != null)
                  Platform.runLater(
                      () -> {
                        var pause = new PauseTransition(Duration.seconds(2));
                        pause.setOnFinished(
                            ignored -> {
                              keepStatus = true;
                              refresher.run();
                            });
                        pause.play();
                      });
              });
    } catch (Exception e) {
      status.error(e);
    }
  }

  public PaneBuilder secondPart(SecondPart secondPart) {
    if (!secondPart.editableKeys().isEmpty()) {
      editorPart(secondPart);
      return this;
    }
    var multiInput =
        secondPart.textInputs().isEmpty()
            ? Optional.<MultiInput>empty()
            : Optional.of(MultiInput.of(secondPart.textInputs()));
    // the inputs may be created as disabled
    multiInput.ifPresent(MultiInput::enable);
    var tableViewClick = Click.of(secondPart.buttonName());
    tableViewClick.action(
        () -> {
          var items = tableViewer.filteredData();
          if (items.isEmpty()) return;
          var invalidKeys = multiInput.map(MultiInput::invalidKeys).orElse(Set.of());
          if (!invalidKeys.isEmpty()) {
            status.text("please check fields: " + invalidKeys);
            return;
          }
          var text = multiInput.map(MultiInput::contents).orElse(Map.of());
          // the click for table view requires only user text inputs.
          var input = Argument.of(List.of(), text);
          // the action changes all displayed rows, so users must know what they are doing
          if (secondPart.confirmation() && !confirm(secondPart.buttonName(), items, input)) return;

          tableViewClick.disable();
          try {
            secondPart
                .action()
                .apply(items, input, status::append)
                .whenComplete(
                    (data, e) -> {
                      tableViewClick.enable();
                      status.error(e);
                    });
          } catch (Exception e) {
            tableViewClick.enable();
            status.error(e);
          }
        });

    secondControl =
        multiInput
            .map(m -> hbox(List.of(m.node(), tableViewClick.node())))
            .orElseGet(() -> hbox(List.of(tableViewClick.node())));
    return this;
  }

  /**
   * @return true if users confirm to run the action on the rows
   */
  private boolean confirm(String action, List<Map<String, Object>> items, Argument input) {
    var limit = 10;
    // the first column is the name of row
    var lines =
        items.stream()
            .limit(limit)
            .map(
                item ->
                    item.entrySet().stream()
                        .findFirst()
                        .map(entry -> entry.getKey() + ": " + entry.getValue())
                        .orElse(""))
            .collect(Collectors.toList());
    if (items.size() > limit) lines.add("... and " + (items.size() - limit) + " more");
    if (!input.nonEmptyTexts().isEmpty()) lines.add("");
    input.nonEmptyTexts().forEach((key, value) -> lines.add(key + " = " + value));

    return confirm(
        action,
        action + " the following " + items.size() + (items.size() == 1 ? " row?" : " rows?"),
        String.join("\n", lines));
  }

  /**
   * @return true if users accept the question
   */
  private boolean confirm(String title, String header, String content) {
    var alert = new Alert(Alert.AlertType.CONFIRMATION);
    alert.initOwner(root.getScene().getWindow());
    alert.setTitle(title);
    alert.setHeaderText(header);
    alert.setContentText(content);
    // the action can't be undone, so pressing ENTER must not run it
    ((Button) alert.getDialogPane().lookupButton(ButtonType.OK)).setDefaultButton(false);
    ((Button) alert.getDialogPane().lookupButton(ButtonType.CANCEL)).setDefaultButton(true);
    return alert.showAndWait().filter(button -> button == ButtonType.OK).isPresent();
  }

  public Node build() {
    var nodes = new ArrayList<Node>();
    if (firstControl != null) nodes.add(firstControl);
    if (tableBlock != null) nodes.add(tableBlock);
    if (secondControl != null) nodes.add(secondControl);
    nodes.add(status.node());
    root.getChildren().setAll(nodes);
    showData(false);
    if (queryPage)
      Shown.register(
          root,
          () -> {
            // the data may be changed by other pages, so it gets reloaded every time
            if (!loading) refresher.run();
          });
    return root;
  }

  /** the table and the second part are useless if there is no data */
  private void showData(boolean hasData) {
    Stream.of(tableBlock, secondControl)
        .filter(node -> node != null)
        .forEach(
            node -> {
              node.setVisible(hasData);
              node.setManaged(hasData);
            });
  }

  private static Pane vbox(List<Node> nodes) {
    var pane = new VBox(10);
    pane.setPadding(new Insets(15));
    pane.getChildren().setAll(nodes);
    pane.setAlignment(Pos.TOP_CENTER);
    return pane;
  }

  private static HBox hbox(List<Node> nodes) {
    var pane = new HBox(10);
    pane.getChildren().setAll(nodes);
    pane.setAlignment(Pos.CENTER_LEFT);
    return pane;
  }
}
