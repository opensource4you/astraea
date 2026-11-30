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
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javafx.application.Platform;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.control.CheckBox;
import javafx.scene.input.KeyCode;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Pane;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.VBox;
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
 * (optional) checkbox to enable, inputs, and button. shown when there is data <br>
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

    Runnable handler =
        () -> {
          var invalidKeys = multiInput.map(MultiInput::invalidKeys).orElse(Set.of());
          if (!invalidKeys.isEmpty()) {
            status.text("please check fields: " + invalidKeys);
            return;
          }

          var argument =
              Argument.of(
                  part.selectBox().map(SelectBox::selectedKeys).orElse(List.of()),
                  multiInput.map(MultiInput::contents).orElse(Map.of()));

          status.cleanup();
          click.disable();
          loading = true;
          try {
            part.tipRefresher()
                .apply(argument, status::append)
                .whenComplete((tips, e) -> tableViewer.tip(tips));
            part.tableRefresher()
                .apply(argument, status::append)
                .whenComplete(
                    (data, e) -> {
                      try {
                        var hasData = data != null && !data.isEmpty();
                        if (hasData) tableViewer.data(data);
                        Platform.runLater(() -> showData(hasData));
                        // tell users the query is done even if there is nothing to show
                        if (e == null && !hasData && queryPage) status.text("no data");
                        status.error(e);
                      } catch (Exception e2) {
                        status.error(e2);
                      } finally {
                        loading = false;
                        click.enable();
                      }
                    });

          } catch (Exception e) {
            status.error(e);
            loading = false;
            click.enable();
          }
        };

    click.action(handler);
    tableViewer.keyAction(
        keyEvent -> {
          if (keyEvent.getCode() == KeyCode.ENTER) handler.run();
        });
    refresher = handler;
    return this;
  }

  public PaneBuilder secondPart(SecondPart secondPart) {
    var multiInput =
        secondPart.textInputs().isEmpty()
            ? Optional.<MultiInput>empty()
            : Optional.of(MultiInput.of(secondPart.textInputs()));
    var tableViewClick = Click.disabled(secondPart.buttonName());
    var checkbox = new CheckBox("enable");
    checkbox
        .selectedProperty()
        .addListener(
            (observable, oldValue, newValue) -> {
              if (checkbox.isSelected()) {
                tableViewClick.enable();
                multiInput.ifPresent(MultiInput::enable);
              } else {
                tableViewClick.disable();
                multiInput.ifPresent(MultiInput::disable);
              }
            });
    tableViewClick.action(
        () -> {
          var items = tableViewer.filteredData();
          if (items.isEmpty()) return;
          var text = multiInput.map(MultiInput::contents).orElse(Map.of());
          // the click for table view requires only user text inputs.
          var input = Argument.of(List.of(), text);

          checkbox.setDisable(true);
          checkbox.setSelected(false);
          try {
            var invalidKeys = multiInput.map(MultiInput::invalidKeys).orElse(Set.of());
            if (!invalidKeys.isEmpty()) {
              status.text("please check fields: " + invalidKeys);
              return;
            }
            secondPart
                .action()
                .apply(items, input, status::append)
                .whenComplete(
                    (data, e) -> {
                      checkbox.setDisable(false);
                      status.error(e);
                    });
          } catch (Exception e) {
            checkbox.setDisable(false);
            status.error(e);
          }
        });

    secondControl =
        multiInput
            .map(m -> hbox(List.of(checkbox, m.node(), tableViewClick.node())))
            .orElseGet(() -> hbox(List.of(checkbox, tableViewClick.node())));
    return this;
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
