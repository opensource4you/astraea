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

import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import javafx.animation.Animation;
import javafx.animation.KeyFrame;
import javafx.animation.PauseTransition;
import javafx.animation.Timeline;
import javafx.application.Platform;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.control.ButtonType;
import javafx.scene.control.Dialog;
import javafx.scene.control.Label;
import javafx.scene.control.MenuButton;
import javafx.scene.control.ProgressBar;
import javafx.scene.control.RadioMenuItem;
import javafx.scene.control.TextField;
import javafx.scene.control.ToggleGroup;
import javafx.scene.control.Tooltip;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.StackPane;
import javafx.scene.layout.VBox;
import javafx.util.Duration;
import org.astraea.gui.Format;
import org.astraea.gui.Logger;
import org.astraea.gui.NotConnectedException;
import org.astraea.gui.Ui;
import org.astraea.gui.button.Click;
import org.astraea.gui.button.SelectBox;
import org.astraea.gui.table.TableViewer;
import org.kordamp.ikonli.feather.Feather;
import org.kordamp.ikonli.javafx.FontIcon;

/**
 * There are two kinds of pages. <br>
 * 1) query page: the first part only reads data (see {@link #QUERY_NAMES}). The data is loaded
 * automatically when the page is displayed. <br>
 * -----------[options]----------- <br>
 * (optional) select box and inputs <br>
 * -----------[toolbar]----------- <br>
 * filter, auto refresh, export, and the button to reload <br>
 * 2) form page: the first part changes something, so it runs only when users click the button. <br>
 * -----------[form]----------- <br>
 * (optional) select box <br>
 * (optional) inputs <br>
 * (required) button <br>
 * <br>
 * Both of them have the following parts under the first part: <br>
 * -----------[message]----------- <br>
 * shown when there is message <br>
 * -----------[table]----------- <br>
 * shown when there is data. Otherwise, the reason is shown <br>
 * -----------[second part]----------- <br>
 * (optional) inputs and button. shown when there is data. It needs confirmation <br>
 */
public class PaneBuilder {

  /** the first part having those names does not change anything */
  private static final Set<String> QUERY_NAMES = Set.of("REFRESH", "DISPLAY");

  /** the names of actions which destroy something */
  private static final Set<String> DANGER_NAMES = Set.of("DELETE", "REMOVE");

  public static PaneBuilder of() {
    return new PaneBuilder(TableViewer.of());
  }

  public static PaneBuilder of(TableViewer tableViewer) {
    return new PaneBuilder(tableViewer);
  }

  private final StatusBar status = new StatusBar();

  private final VBox root = new VBox(12);

  // the table, or the reason why there is no table
  private final StackPane content = new StackPane();

  private final ProgressBar progress = new ProgressBar();

  private final Label waiting = new Label();

  private final TableViewer tableViewer;

  private Node topNode;

  private Node firstControl;

  private Node tableBlock;

  private Node secondControl;

  private Runnable refresher;

  private boolean queryPage = false;

  private volatile boolean loading = false;

  private volatile boolean hasData = false;

  // the message of action must survive the refresh following the action
  private volatile boolean keepStatus = false;

  private long loadingSince = 0;

  private PaneBuilder(TableViewer tableViewer) {
    this.tableViewer = tableViewer;
  }

  /**
   * @param node shown on the top of page
   */
  public PaneBuilder top(Node node) {
    this.topNode = node;
    return this;
  }

  public PaneBuilder firstPart(FirstPart part) {
    var click = Click.of(part.clickName());
    var danger =
        part.danger() || DANGER_NAMES.stream().anyMatch(part.clickName().toUpperCase()::contains);
    click.danger(danger);
    var multiInput =
        part.textInputs().isEmpty()
            ? Optional.<MultiInput>empty()
            : Optional.of(MultiInput.of(part.textInputs()));
    queryPage = QUERY_NAMES.contains(part.clickName());
    tableViewer.quickFilters(part.quickFilters());
    if (queryPage) {
      click.tip("reload the data (F5)");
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
      waiting.getStyleClass().add("total-label");
      toolbar.getChildren().addAll(waiting, autoRefresh(), tableViewer.toolsNode(), click.node());
      var nodes = new ArrayList<Node>();
      var options = new ArrayList<Node>();
      part.selectBox().map(SelectBox::node).ifPresent(options::add);
      multiInput.map(MultiInput::node).ifPresent(options::add);
      if (!options.isEmpty()) {
        var box = hbox(options);
        box.getStyleClass().add("options");
        nodes.add(box);
      }
      nodes.add(toolbar);
      var box = new VBox(10);
      box.getChildren().setAll(nodes);
      firstControl = box;
      tableBlock = tableViewer.node();
    } else {
      var nodes = new ArrayList<Node>();
      if (!part.description().isBlank()) {
        var description = new Label(part.description());
        description.setWrapText(true);
        // the table must not squeeze the description into a single line
        description.setMinHeight(Region.USE_PREF_SIZE);
        description.getStyleClass().add("form-description");
        nodes.add(description);
      }
      part.selectBox().map(SelectBox::node).ifPresent(nodes::add);
      multiInput.map(MultiInput::node).ifPresent(nodes::add);
      var buttons = hbox(List.of(click.node()));
      buttons.setAlignment(Pos.CENTER_RIGHT);
      nodes.add(buttons);
      var form = new VBox(16);
      form.getChildren().setAll(nodes);
      form.getStyleClass().add("form-card");
      form.setMaxWidth(760);
      form.setMinHeight(Region.USE_PREF_SIZE);
      var box = new HBox(form);
      box.setMinHeight(Region.USE_PREF_SIZE);
      HBox.setHgrow(form, Priority.ALWAYS);
      box.setAlignment(Pos.TOP_LEFT);
      firstControl = box;
      var block = new VBox(10);
      var tools = hbox(List.of());
      tableViewer
          .queryNode()
          .ifPresent(
              query -> {
                HBox.setHgrow(query, Priority.ALWAYS);
                tools.getChildren().add(query);
              });
      tools.getChildren().add(tableViewer.toolsNode());
      block.getChildren().addAll(tools, tableViewer.node());
      VBox.setVgrow(tableViewer.node(), Priority.ALWAYS);
      tableBlock = block;
    }

    // the running action which can be stopped by users
    var running = new AtomicReference<CompletableFuture<?>>();
    Logger logger = status::append;
    Runnable handler =
        () -> {
          if (loading) {
            if (part.cancellable()) {
              var current = running.get();
              if (current != null) current.cancel(false);
            }
            return;
          }
          var invalidKeys = multiInput.map(MultiInput::invalidKeys).orElse(Set.of());
          if (!invalidKeys.isEmpty()) {
            status.text("please check the fields: " + String.join(", ", invalidKeys));
            return;
          }

          var argument =
              Argument.of(
                  part.selectBox().map(SelectBox::selectedKeys).orElse(List.of()),
                  multiInput.map(MultiInput::contents).orElse(Map.of()));

          try {
            var question = part.confirmation().map(f -> f.apply(argument));
            if (question.isPresent()
                && !Dialogs.confirm(root, part.clickName(), question.get(), "")) return;
          } catch (Exception e) {
            status.error(e, null);
            return;
          }

          if (!keepStatus) status.cleanup();
          keepStatus = false;
          // the result of form must be noticed by users
          status.important(!queryPage);
          var start = System.nanoTime();
          loading(true);
          if (part.cancellable()) {
            click.text("STOP");
            click.danger(true);
          } else click.disable();
          Consumer<Runnable> finish =
              action ->
                  Platform.runLater(
                      () -> {
                        loading(false);
                        click.text(part.clickName());
                        click.danger(danger);
                        click.enable();
                        action.run();
                      });
          try {
            part.tipRefresher()
                .apply(argument, logger)
                .whenComplete((tips, e) -> tableViewer.tip(tips));
            var stage = part.tableRefresher().apply(argument, logger);
            running.set(stage.toCompletableFuture());
            stage.whenComplete(
                (data, e) -> finish.accept(() -> loaded(part, data, e, System.nanoTime() - start)));
          } catch (Exception e) {
            finish.accept(() -> loaded(part, null, e, System.nanoTime() - start));
          }
        };

    click.action(handler);
    multiInput.ifPresent(inputs -> inputs.onSubmit(handler));
    refresher = handler;
    return this;
  }

  /** show the result of first part. It is called by the UI thread. */
  private void loaded(
      FirstPart part, Map<String, List<Map<String, Object>>> data, Throwable error, long nanos) {
    try {
      var cause = error == null ? null : Format.unwrap(error);
      // the action stopped by users is not an error
      if (cause instanceof CancellationException) return;
      if (cause instanceof NotConnectedException notConnected) {
        status.cleanup();
        hasData = false;
        show(
            EmptyState.of(
                Feather.WIFI_OFF,
                notConnected.title(),
                notConnected.getMessage(),
                "Go to connection",
                () -> Ui.open("connection")));
        return;
      }
      if (cause != null) {
        status.error(cause, queryPage ? refresher : null);
        // the previous data is still useful, so it is kept
        if (queryPage && !hasData)
          show(
              EmptyState.of(
                  Feather.ALERT_TRIANGLE,
                  "Failed to load",
                  Format.message(cause),
                  "Retry",
                  refresher));
        return;
      }
      if (data != null && !data.isEmpty()) {
        hasData = true;
        tableViewer.data(data);
        tableViewer.note(
            "updated at "
                + LocalTime.now().truncatedTo(ChronoUnit.SECONDS)
                + " ("
                + Math.max(1, nanos / 1_000_000)
                + " ms)");
        show(null);
        return;
      }
      if (queryPage) {
        hasData = false;
        // tell users the query is done even if there is nothing to show
        show(
            EmptyState.of(
                Feather.INBOX, part.emptyTitle(), part.emptyMessage(), "Reload", refresher));
      }
    } catch (Exception e) {
      status.error(e, null);
    }
  }

  /**
   * @param loading true if the first part is running
   */
  private void loading(boolean loading) {
    this.loading = loading;
    this.loadingSince = System.nanoTime();
    Runnable update =
        () -> {
          progress.setVisible(loading);
          if (!loading) waiting.setText("");
        };
    if (Platform.isFxApplicationThread()) update.run();
    else Platform.runLater(update);
  }

  /**
   * @return the menu to reload the data periodically. The reload happens only when the page is
   *     displayed.
   */
  private Node autoRefresh() {
    var button = new MenuButton("auto: off");
    button.setGraphic(new FontIcon(Feather.CLOCK));
    button.getStyleClass().addAll("flat", "tool-button");
    button.setMinWidth(Region.USE_PREF_SIZE);
    button.setTooltip(new Tooltip("reload the data periodically while this page is displayed"));
    var group = new ToggleGroup();
    var timeline = new AtomicReference<Timeline>();
    for (var seconds : List.of(0, 5, 10, 30, 60)) {
      var item = new RadioMenuItem(seconds == 0 ? "off" : "every " + seconds + " seconds");
      item.setToggleGroup(group);
      item.setSelected(seconds == 0);
      item.setOnAction(
          ignored -> {
            var previous = timeline.getAndSet(null);
            if (previous != null) previous.stop();
            button.setText(seconds == 0 ? "auto: off" : "auto: " + seconds + "s");
            if (seconds == 0) return;
            var next =
                new Timeline(
                    new KeyFrame(
                        Duration.seconds(seconds),
                        tick -> {
                          // the hidden page is not reloaded
                          if (root.getScene() == null || loading || refresher == null) return;
                          keepStatus = true;
                          refresher.run();
                        }));
            next.setCycleCount(Animation.INDEFINITE);
            next.play();
            timeline.set(next);
          });
      button.getItems().add(item);
    }
    return button;
  }

  /** users alter a value by choosing the cell, so there is no input under the table. */
  private void editorPart(SecondPart secondPart) {
    tableViewer.editor(
        (key, rows) -> {
          if (secondPart.editableKeys().contains(key)) alter(secondPart, key, rows);
          else status.text("\"" + key + "\" can't be altered");
        });
    var hint =
        new Label(
            "double-click a value to alter it. Select several rows and use the right-click menu to"
                + " alter them together");
    hint.getStyleClass().add("total-label");
    var box = hbox(List.of(hint));
    box.setAlignment(Pos.CENTER_LEFT);
    secondControl = box;
  }

  private static String name(Map<String, Object> item) {
    return item.entrySet().stream()
        .findFirst()
        .map(entry -> entry.getKey() + "=" + Format.raw(entry.getValue()))
        .orElse("");
  }

  /**
   * ask the new value and then run the action.
   *
   * @param key to alter
   * @param items the rows to alter
   */
  private void alter(SecondPart secondPart, String key, List<Map<String, Object>> items) {
    if (items.isEmpty()) {
      status.text("there is no row to alter");
      return;
    }
    // show the current value if all rows have the same value
    var values = items.stream().map(item -> Format.raw(item.get(key))).distinct().toList();
    var value = new TextField(values.size() == 1 ? values.get(0) : "");
    var limit = 10;
    var target =
        new Label(
            "applied to "
                + Format.plural(items.size(), "row")
                + ": "
                + items.stream()
                    .limit(limit)
                    .map(PaneBuilder::name)
                    .collect(Collectors.joining(", "))
                + (items.size() > limit ? " ..." : ""));
    target.setWrapText(true);
    var content = new VBox(10);
    tableViewer
        .tip(key)
        .ifPresent(
            tip -> {
              var description = new Label(tip);
              description.setWrapText(true);
              description.getStyleClass().add("text-muted");
              content.getChildren().add(description);
            });
    if (values.size() > 1) {
      var current = new Label("the rows have different values: " + String.join(", ", values));
      current.setWrapText(true);
      current.getStyleClass().add("text-muted");
      content.getChildren().add(current);
    }
    var note = new Label("the empty value restores the default");
    note.getStyleClass().add("total-label");
    content.getChildren().addAll(value, target, note);
    content.setPrefWidth(500);
    var dialog = new Dialog<ButtonType>();
    Dialogs.style(dialog, root);
    dialog.setTitle(secondPart.buttonName());
    dialog.setHeaderText("alter " + key);
    dialog.getDialogPane().setContent(content);
    dialog.getDialogPane().getButtonTypes().addAll(ButtonType.OK, ButtonType.CANCEL);
    Platform.runLater(value::requestFocus);
    if (dialog.showAndWait().filter(button -> button == ButtonType.OK).isEmpty()) return;
    var text = value.getText() == null ? "" : value.getText().trim();
    var input =
        Argument.of(
            List.of(), Map.of(key, text.isEmpty() ? Optional.<String>empty() : Optional.of(text)));
    run(secondPart, items, input, null, 2);
  }

  /**
   * run the action of second part, and then reload the table to show the result.
   *
   * @param click the button to disable during the action. It could be null
   * @param delay the seconds to wait before reloading the table. The cluster applies the change
   *     asynchronously.
   */
  private void run(
      SecondPart secondPart,
      List<Map<String, Object>> items,
      Argument input,
      Click click,
      int delay) {
    status.cleanup();
    status.important(true);
    if (click != null) click.disable();
    Runnable done =
        () -> {
          if (click != null) click.enable();
        };
    try {
      secondPart
          .action()
          .apply(items, input, status::append)
          .whenComplete(
              (data, e) -> {
                done.run();
                status.error(e, null);
                // show the result of action
                if (e == null && refresher != null && queryPage)
                  Platform.runLater(
                      () -> {
                        var pause = new PauseTransition(Duration.seconds(delay));
                        pause.setOnFinished(
                            ignored -> {
                              keepStatus = true;
                              refresher.run();
                            });
                        pause.play();
                      });
              });
    } catch (Exception e) {
      done.run();
      status.error(e, null);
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
    var name = secondPart.buttonName();
    var danger =
        secondPart.danger() || DANGER_NAMES.stream().anyMatch(name.toUpperCase()::contains);
    var tableViewClick = Click.of(name);
    tableViewClick.danger(danger);
    // the button tells users how many rows get changed
    if (!secondPart.global()) {
      Runnable label =
          () -> {
            var selected = tableViewer.selectedCount();
            var targets = tableViewer.targetData().size();
            if (danger) {
              // the dangerous action never guesses the rows
              tableViewClick.text(selected > 0 ? name + " " + selected + " selected" : name);
              tableViewClick.tip(
                  "select the rows first. Click a row, and use Ctrl or Shift to select more"
                      + " rows");
              if (selected > 0) tableViewClick.enable();
              else tableViewClick.disable();
              return;
            }
            tableViewClick.text(
                selected > 0 ? name + " " + selected + " selected" : name + " all " + targets);
            tableViewClick.tip(
                "the action is applied to the selected rows. If no row is selected, it is applied"
                    + " to all rows shown by the table");
          };
      tableViewer.onChange(label);
    }
    Runnable action =
        () -> {
          if (danger && !secondPart.global() && tableViewer.selectedCount() == 0) {
            status.text("select the rows to " + name.toLowerCase() + " first");
            return;
          }
          var items = tableViewer.targetData();
          if (items.isEmpty() && !secondPart.global()) {
            status.text("there is no row to " + name.toLowerCase());
            return;
          }
          var invalidKeys = multiInput.map(MultiInput::invalidKeys).orElse(Set.of());
          if (!invalidKeys.isEmpty()) {
            status.text("please check the fields: " + String.join(", ", invalidKeys));
            return;
          }
          var text = multiInput.map(MultiInput::contents).orElse(Map.of());
          // the click for table view requires only user text inputs.
          var input = Argument.of(List.of(), text);
          // the action changes the rows, so users must know what they are doing
          if (secondPart.confirmation() && !confirm(name, items, input, danger)) return;
          run(secondPart, items, input, tableViewClick, 1);
        };
    tableViewClick.action(action);
    multiInput.ifPresent(inputs -> inputs.onSubmit(action));

    var spacer = new Region();
    HBox.setHgrow(spacer, Priority.ALWAYS);
    secondControl =
        multiInput
            .map(m -> hbox(List.of(m.node(), spacer, tableViewClick.node())))
            .orElseGet(() -> hbox(List.of(spacer, tableViewClick.node())));
    ((HBox) secondControl).setAlignment(Pos.BOTTOM_LEFT);
    secondControl.getStyleClass().add("action-bar");
    return this;
  }

  /**
   * @return true if users confirm to run the action on the rows
   */
  private boolean confirm(
      String action, List<Map<String, Object>> items, Argument input, boolean danger) {
    var limit = 10;
    // the first column is the name of row
    var lines =
        items.stream()
            .limit(limit)
            .map(
                item ->
                    item.entrySet().stream()
                        .findFirst()
                        .map(entry -> entry.getKey() + ": " + Format.raw(entry.getValue()))
                        .orElse(""))
            .collect(Collectors.toList());
    if (items.size() > limit) lines.add("... and " + (items.size() - limit) + " more");
    if (!input.nonEmptyTexts().isEmpty()) lines.add("");
    input.nonEmptyTexts().forEach((key, value) -> lines.add(key + " = " + value));
    var header = action + " the following " + Format.plural(items.size(), "row") + "?";
    var detail = String.join("\n", lines);
    return danger
        ? Dialogs.confirmByTyping(root, action, header, detail, action.toLowerCase())
        : Dialogs.confirm(root, action, header, detail);
  }

  public Node build() {
    progress.setMaxWidth(Double.MAX_VALUE);
    progress.getStyleClass().addAll("small", "loading-bar");
    progress.setVisible(false);
    content.getStyleClass().add("page-content");
    VBox.setVgrow(content, Priority.ALWAYS);
    var nodes = new ArrayList<Node>();
    if (topNode != null) nodes.add(topNode);
    if (firstControl != null) nodes.add(firstControl);
    nodes.add(progress);
    nodes.add(status.node());
    nodes.add(content);
    if (secondControl != null) nodes.add(secondControl);
    root.getChildren().setAll(nodes);
    root.getStyleClass().add("page");
    root.setAlignment(Pos.TOP_LEFT);
    show(queryPage ? new Region() : null);
    if (!queryPage) showTable(false);

    // show how long users have waited for the slow request
    var timer =
        new Timeline(
            new KeyFrame(
                Duration.seconds(1),
                tick -> {
                  if (!loading) return;
                  var seconds = (System.nanoTime() - loadingSince) / 1_000_000_000L;
                  if (seconds >= 2) waiting.setText("loading ... " + seconds + "s");
                }));
    timer.setCycleCount(Animation.INDEFINITE);
    root.sceneProperty()
        .addListener(
            (o, previous, scene) -> {
              if (scene == null) timer.stop();
              else timer.play();
            });

    if (queryPage) {
      Runnable reload =
          () -> {
            if (!loading && refresher != null) refresher.run();
          };
      // the data may be changed by other pages, so it gets reloaded every time
      Hooks.register(root, Hooks.SHOWN, reload);
      Hooks.register(root, Hooks.REFRESH, reload);
    } else if (refresher != null) Hooks.register(root, Hooks.SUBMIT, refresher);
    Hooks.register(root, Hooks.FILTER, (Consumer<String>) tableViewer::query);
    Hooks.register(root, Hooks.FOCUS_FILTER, (Runnable) tableViewer::focusQuery);
    Hooks.register(root, Hooks.EXPORT, (Runnable) tableViewer::export);
    return root;
  }

  /**
   * @param placeholder shown instead of the table. null shows the table
   */
  private void show(Node placeholder) {
    Runnable update =
        () -> {
          if (placeholder == null) {
            if (tableBlock != null) content.getChildren().setAll(tableBlock);
            showTable(true);
          } else {
            content.getChildren().setAll(placeholder);
            showTable(false);
          }
        };
    if (Platform.isFxApplicationThread()) update.run();
    else Platform.runLater(update);
  }

  /** the second part is useless if there is no data */
  private void showTable(boolean visible) {
    if (secondControl != null) {
      secondControl.setVisible(visible);
      secondControl.setManaged(visible);
    }
    if (!queryPage) {
      // the form page has no placeholder, so the empty content takes no space
      content.setVisible(visible);
      content.setManaged(visible);
    }
  }

  private static HBox hbox(List<Node> nodes) {
    var pane = new HBox(10);
    pane.getChildren().setAll(nodes);
    pane.setAlignment(Pos.CENTER_LEFT);
    return pane;
  }
}
