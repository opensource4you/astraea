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
package org.astraea.gui.table;

import atlantafx.base.controls.CustomTextField;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javafx.animation.PauseTransition;
import javafx.application.Platform;
import javafx.beans.property.ReadOnlyObjectWrapper;
import javafx.event.EventHandler;
import javafx.geometry.Pos;
import javafx.geometry.Side;
import javafx.scene.Node;
import javafx.scene.control.Button;
import javafx.scene.control.ContextMenu;
import javafx.scene.control.Label;
import javafx.scene.control.MenuItem;
import javafx.scene.control.TableColumn;
import javafx.scene.control.TableView;
import javafx.scene.control.Tooltip;
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;
import javafx.scene.input.KeyCode;
import javafx.scene.input.KeyCodeCombination;
import javafx.scene.input.KeyCombination;
import javafx.scene.input.KeyEvent;
import javafx.scene.input.MouseButton;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.util.Duration;
import org.astraea.common.MapUtils;
import org.astraea.gui.Query;
import org.astraea.gui.pane.Slide;
import org.kordamp.ikonli.feather.Feather;
import org.kordamp.ikonli.javafx.FontIcon;

public interface TableViewer {

  Node node();

  /**
   * @return the field used to filter the data. It is empty if the query is disabled. The caller
   *     decides where to put it.
   */
  Optional<Node> queryNode();

  void data(Map<String, List<Map<String, Object>>> data);

  void tip(Map<String, String> tips);

  List<Map<String, Object>> filteredData();

  /**
   * @param editor called with the name of column when users want to edit a cell. Users ask it by
   *     double-clicking the cell or by the menu of right click.
   */
  void editor(Consumer<String> editor);

  String QUERY_TIP =
      """
      type any text to find the rows containing it.
      the following operators filter rows by column:
        topic=chia        the value equals to chia (wildcard is supported: topic=chia*)
        size>10GB         the value is bigger than 10GB (also >=, <, <=, ==)
        topic=            the value is empty
      conditions are combined by && and ||\
      """;

  /**
   * @return true if the table has many columns but few rows. Such table is hard to read since users
   *     have to scroll it horizontally
   */
  private static boolean wide(List<Map<String, Object>> rows) {
    return rows.size() <= 5 && rows.stream().anyMatch(row -> row.size() > 15);
  }

  /**
   * switch the rows and the columns. Each column of origin table becomes a row, and each row of
   * origin table becomes a column.
   */
  private static List<Map<String, Object>> rotated(List<Map<String, Object>> rows) {
    var keys =
        rows.stream()
            .flatMap(row -> row.keySet().stream())
            .collect(Collectors.toCollection(LinkedHashSet::new));
    if (keys.isEmpty()) return rows;
    // the first column is the name of row, so it is used to name the new columns
    var first = keys.iterator().next();
    var names = rows.stream().map(row -> first + "=" + row.get(first)).toList();
    var unique = rows.size() > 1 && Set.copyOf(names).size() == names.size();
    return keys.stream()
        .map(
            key -> {
              var result = new LinkedHashMap<String, Object>();
              result.put("name", key);
              for (var index = 0; index != rows.size(); ++index) {
                var value = rows.get(index).get(key);
                result.put(
                    rows.size() == 1 ? "value" : unique ? names.get(index) : "value " + index,
                    value == null ? "" : value);
              }
              return (Map<String, Object>) result;
            })
        .toList();
  }

  private static String summary(int filtered, int total) {
    return filtered == total ? "total: " + total : filtered + " / " + total;
  }

  class CopyableEvent implements EventHandler<KeyEvent> {
    private static final List<KeyCodeCombination> COPY_CELL =
        List.of(
            new KeyCodeCombination(KeyCode.C, KeyCombination.CONTROL_DOWN),
            new KeyCodeCombination(KeyCode.C, KeyCombination.SHORTCUT_DOWN));

    private static final List<KeyCodeCombination> COPY_ALL =
        List.of(
            new KeyCodeCombination(KeyCode.A, KeyCombination.CONTROL_DOWN),
            new KeyCodeCombination(KeyCode.A, KeyCombination.SHORTCUT_DOWN));

    @Override
    public void handle(KeyEvent event) {
      if (event.getSource() instanceof javafx.scene.control.TableView) {
        var tableView = (javafx.scene.control.TableView<Map<String, Object>>) event.getSource();
        if (COPY_CELL.stream().anyMatch(c -> c.match(event))) {
          var pos = tableView.getFocusModel().getFocusedCell();
          if (pos.getRow() >= 0) {
            var item = tableView.getItems().get(pos.getRow());
            var value = pos.getTableColumn().getCellObservableValue(item).getValue();
            var clipboardContent = new ClipboardContent();
            clipboardContent.putString(value.toString());
            Clipboard.getSystemClipboard().setContent(clipboardContent);
          }
        }

        if (COPY_ALL.stream().anyMatch(c -> c.match(event))) {
          var items = List.copyOf(tableView.getItems());
          var keys =
              items.stream()
                  .flatMap(a -> a.keySet().stream())
                  .distinct()
                  .collect(Collectors.toList());
          var stringBuilder = new StringBuilder();
          stringBuilder.append(String.join(",", keys)).append("\n");
          items.forEach(
              item ->
                  stringBuilder
                      .append(
                          keys.stream()
                              .map(key -> item.getOrDefault(key, "").toString())
                              .collect(Collectors.joining(",")))
                      .append("\n"));
          if (stringBuilder.length() > 0) {
            var clipboardContent = new ClipboardContent();
            clipboardContent.putString(stringBuilder.toString());
            Clipboard.getSystemClipboard().setContent(clipboardContent);
          }
        }
      }
    }
  }

  /**
   * @return the width making both header and content readable
   */
  private static double width(String key, List<Map<String, Object>> rows) {
    var length =
        Math.max(
            key.length(),
            rows.stream()
                .map(row -> row.get(key))
                .filter(Objects::nonNull)
                .mapToInt(value -> value.toString().length())
                .max()
                .orElse(0));
    // the wide content must not take the whole table
    return Math.max(80, Math.min(length, 60) * 9 + 36);
  }

  static TableViewer disableQuery() {
    return of(false);
  }

  static TableViewer of() {
    return of(true);
  }

  private static TableViewer of(boolean enableQuery) {
    var queryField = new CustomTextField();
    queryField.setPromptText("filter by any text, or by column like topic=chia && size>10GB");
    queryField.setTooltip(new Tooltip(QUERY_TIP));
    var clear = new Label("\u00d7");
    clear.getStyleClass().add("query-clear");
    clear.setOnMouseClicked(ignored -> queryField.clear());
    clear.visibleProperty().bind(queryField.textProperty().isNotEmpty());
    queryField.setLeft(new FontIcon(Feather.SEARCH));
    queryField.setRight(clear);
    Supplier<Query> querySupplier = () -> enableQuery ? Query.of(queryField.getText()) : Query.ALL;
    var totalLabel = new Label();
    totalLabel.getStyleClass().add("total-label");
    var rotateButton = new Button("rotate");
    rotateButton.getStyleClass().add("flat");
    rotateButton.setTooltip(new Tooltip("switch the rows and the columns of table"));
    var spacer = new Region();
    HBox.setHgrow(spacer, Priority.ALWAYS);
    var bottom = new HBox(totalLabel, spacer, rotateButton);
    bottom.setAlignment(Pos.CENTER_LEFT);
    var borderPane = new BorderPane();
    borderPane.setBottom(bottom);
    Consumer<String> updateTotal = text -> Platform.runLater(() -> totalLabel.setText(text));
    return new TableViewer() {

      private volatile Slide<TableView<Map<String, Object>>> slide;
      private volatile Map<String, List<Map<String, Object>>> allData = Map.of();
      private volatile Map<String, List<Map<String, Object>>> allFilteredData = Map.of();

      // the data shown by tables. It is different from the origin data if the table is rotated
      private volatile Map<String, List<Map<String, Object>>> displaySource = Map.of();
      private volatile Map<String, List<Map<String, Object>>> displayData = Map.of();

      // null means the wide table gets rotated automatically
      private volatile Boolean rotation = null;
      private volatile boolean rotated = false;

      private volatile Map<String, String> tips = Map.of();

      private volatile Query validQuery = Query.ALL;

      private volatile Consumer<String> editor = null;

      /** find the origin column of selected cell, and then pass it to the editor */
      private void edit(String name, TableView<Map<String, Object>> table) {
        var current = editor;
        var cells = table.getSelectionModel().getSelectedCells();
        if (current == null || cells.isEmpty()) return;
        var cell = cells.get(0);
        if (cell.getRow() < 0 || cell.getRow() >= table.getItems().size()) return;
        var rows = allData.get(name);
        // each row of rotated table is a column of origin table
        var key =
            rows != null && rotate(rows)
                ? table.getItems().get(cell.getRow()).get("name")
                : cell.getTableColumn() == null ? null : cell.getTableColumn().getText();
        if (key != null) current.accept(key.toString());
      }

      {
        // filter the data when users stop typing
        var pause = new PauseTransition(Duration.millis(200));
        pause.setOnFinished(ignored -> refresh());
        queryField.textProperty().addListener((o, previous, now) -> pause.playFromStart());
        rotateButton.setOnAction(
            ignored -> {
              rotation = !rotated;
              refresh();
            });
      }

      private boolean rotate(List<Map<String, Object>> rows) {
        var current = rotation;
        return current == null ? wide(rows) : current;
      }

      private void update(Query query) {
        rotated = allData.values().stream().anyMatch(this::rotate);
        displaySource =
            allData.entrySet().stream()
                .collect(
                    MapUtils.toLinkedHashMap(
                        Map.Entry::getKey,
                        e -> rotate(e.getValue()) ? rotated(e.getValue()) : e.getValue()));
        displayData = filter(displaySource, query);
        // the action is applied to the origin rows, and the rotated table can't filter them
        allFilteredData =
            allData.entrySet().stream()
                .collect(
                    MapUtils.toLinkedHashMap(
                        Map.Entry::getKey,
                        e -> rotate(e.getValue()) ? e.getValue() : displayData.get(e.getKey())));
      }

      private Map<String, List<Map<String, Object>>> filter(
          Map<String, List<Map<String, Object>>> data, Query query) {
        Map<String, List<Map<String, Object>>> result =
            data.entrySet().stream()
                .collect(
                    MapUtils.toLinkedHashMap(
                        Map.Entry::getKey,
                        e ->
                            e.getValue().stream()
                                .filter(query::required)
                                .map(
                                    item -> {
                                      var requiredKeys = new LinkedHashSet<String>();
                                      item.keySet().stream()
                                          .findFirst()
                                          .ifPresent(requiredKeys::add);
                                      item.keySet().stream()
                                          .skip(0)
                                          .filter(query::required)
                                          .forEach(requiredKeys::add);
                                      item.keySet().stream()
                                          .filter(k -> !query.required(k))
                                          .forEach(requiredKeys::add);
                                      return requiredKeys.stream()
                                          .collect(MapUtils.toLinkedHashMap(k -> k, item::get));
                                    })
                                .collect(Collectors.toUnmodifiableList())));
        return result;
      }

      private void refresh() {
        if (allData.isEmpty()) return;
        try {
          var query = querySupplier.get();
          update(query);
          validQuery = query;
        } catch (RuntimeException e) {
          // the query is incomplete, so the previous one is still used
          update(validQuery);
        }

        var allTables =
            displayData.keySet().stream()
                .collect(
                    MapUtils.toLinkedHashMap(
                        Function.identity(),
                        name -> {
                          var table = new TableView<Map<String, Object>>();
                          table.getSelectionModel().setCellSelectionEnabled(true);
                          table.setOnKeyPressed(new CopyableEvent());
                          if (editor != null) {
                            table.setOnMouseClicked(
                                event -> {
                                  if (event.getButton() == MouseButton.PRIMARY
                                      && event.getClickCount() == 2) edit(name, table);
                                });
                            var item = new MenuItem("alter");
                            item.setOnAction(ignored -> edit(name, table));
                            table.setContextMenu(new ContextMenu(item));
                          }
                          table.setPlaceholder(new Label("no matching rows"));
                          // users can hide the columns by the menu
                          table.setTableMenuButtonVisible(true);
                          var filteredData = displayData.get(name);
                          var sortName =
                              table.getSortOrder().isEmpty()
                                  ? filteredData.isEmpty() || filteredData.get(0).isEmpty()
                                      ? null
                                      : filteredData.get(0).entrySet().iterator().next().getKey()
                                  : table.getSortOrder().get(0).getText();
                          var sortType =
                              table.getSortOrder().isEmpty()
                                  ? TableColumn.SortType.ASCENDING
                                  : table.getSortOrder().get(0).getSortType();
                          // keep the columns even if no row matches
                          var columnSource =
                              filteredData.isEmpty() ? displaySource.get(name) : filteredData;
                          var columns =
                              columnSource.stream()
                                  .map(Map::keySet)
                                  .sorted(
                                      Comparator.comparingInt((Set<String> o) -> o.size())
                                          .reversed())
                                  .flatMap(Collection::stream)
                                  .collect(Collectors.toCollection(LinkedHashSet::new))
                                  .stream()
                                  .map(
                                      key -> {
                                        var col = new TableColumn<Map<String, Object>, Object>(key);
                                        col.setPrefWidth(width(key, filteredData));
                                        col.setCellValueFactory(
                                            param -> {
                                              var obj = param.getValue().get(key);
                                              return new ReadOnlyObjectWrapper<>(
                                                  obj == null ? "" : obj);
                                            });
                                        var factory = col.getCellFactory();
                                        col.setCellFactory(
                                            column -> {
                                              var cell = factory.call(column);
                                              var tipString = tips.get(key);
                                              if (tipString != null && !tipString.isBlank()) {
                                                var tip = new Tooltip(tipString);
                                                tip.setPrefWidth(300);
                                                tip.setWrapText(true);
                                                cell.setTooltip(tip);
                                              }
                                              return cell;
                                            });
                                        return col;
                                      })
                                  .toList();
                          Runnable updater =
                              () -> {
                                table.getColumns().setAll(columns);
                                // few columns can share the width to avoid horizontal scrolling
                                if (columns.size() <= 8)
                                  table.setColumnResizePolicy(
                                      TableView.CONSTRAINED_RESIZE_POLICY_FLEX_LAST_COLUMN);
                                table.getItems().setAll(filteredData);
                                columns.stream()
                                    .filter(c -> sortName != null && c.getText().equals(sortName))
                                    .findFirst()
                                    .ifPresent(
                                        c -> {
                                          table.getSortOrder().add(c);
                                          c.setSortType(sortType);
                                          c.setSortable(true);
                                        });
                              };
                          if (Platform.isFxApplicationThread()) updater.run();
                          else Platform.runLater(updater);
                          return table;
                        }));
        slide =
            Slide.of(
                Side.BOTTOM,
                allTables,
                (name, t) ->
                    updateTotal.accept(
                        summary(displayData.get(name).size(), displaySource.get(name).size())));
        Platform.runLater(() -> borderPane.setCenter(slide.node()));
      }

      @Override
      public Node node() {
        return borderPane;
      }

      @Override
      public Optional<Node> queryNode() {
        return enableQuery ? Optional.of(queryField) : Optional.empty();
      }

      @Override
      public void data(Map<String, List<Map<String, Object>>> data) {
        this.allData = data;
        refresh();
      }

      @Override
      public void editor(Consumer<String> editor) {
        this.editor = editor;
      }

      @Override
      public void tip(Map<String, String> tips) {
        this.tips = tips;
      }

      @Override
      public List<Map<String, Object>> filteredData() {
        var current = slide;
        if (current == null) return List.of();
        var selected = current.selected();
        var filteredData = allFilteredData.get(selected.getKey());
        if (filteredData == null) return List.of();
        return filteredData;
      }
    };
  }
}
