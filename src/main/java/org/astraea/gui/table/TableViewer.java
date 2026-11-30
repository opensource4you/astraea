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
import javafx.geometry.Side;
import javafx.scene.Node;
import javafx.scene.control.Label;
import javafx.scene.control.TableColumn;
import javafx.scene.control.TableView;
import javafx.scene.control.Tooltip;
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;
import javafx.scene.input.KeyCode;
import javafx.scene.input.KeyCodeCombination;
import javafx.scene.input.KeyCombination;
import javafx.scene.input.KeyEvent;
import javafx.scene.layout.BorderPane;
import javafx.util.Duration;
import org.astraea.common.MapUtils;
import org.astraea.gui.Query;
import org.astraea.gui.pane.Slide;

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

  String QUERY_TIP =
      """
      type any text to find the rows containing it.
      the following operators filter rows by column:
        topic=chia        the value equals to chia (wildcard is supported: topic=chia*)
        size>10GB         the value is bigger than 10GB (also >=, <, <=, ==)
        topic=            the value is empty
      conditions are combined by && and ||\
      """;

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
    return Math.max(110, Math.min(length, 60) * 9 + 36);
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
    queryField.setRight(clear);
    Supplier<Query> querySupplier = () -> enableQuery ? Query.of(queryField.getText()) : Query.ALL;
    var totalLabel = new Label();
    totalLabel.getStyleClass().add("total-label");
    var borderPane = new BorderPane();
    borderPane.setBottom(totalLabel);
    Consumer<String> updateTotal = text -> Platform.runLater(() -> totalLabel.setText(text));
    return new TableViewer() {

      private volatile Slide<TableView<Map<String, Object>>> slide;
      private volatile Map<String, List<Map<String, Object>>> allData = Map.of();
      private volatile Map<String, List<Map<String, Object>>> allFilteredData = Map.of();

      private volatile Map<String, String> tips = Map.of();

      private volatile Query validQuery = Query.ALL;

      {
        // filter the data when users stop typing
        var pause = new PauseTransition(Duration.millis(200));
        pause.setOnFinished(ignored -> refresh());
        queryField.textProperty().addListener((o, previous, now) -> pause.playFromStart());
      }

      private Map<String, List<Map<String, Object>>> filter(Query query) {
        Map<String, List<Map<String, Object>>> result =
            allData.entrySet().stream()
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
          allFilteredData = filter(query);
          validQuery = query;
        } catch (RuntimeException e) {
          // the query is incomplete, so the previous one is still used
          allFilteredData = filter(validQuery);
        }

        var allTables =
            allFilteredData.keySet().stream()
                .collect(
                    MapUtils.toLinkedHashMap(
                        Function.identity(),
                        name -> {
                          var table = new TableView<Map<String, Object>>();
                          table.getSelectionModel().setCellSelectionEnabled(true);
                          table.setOnKeyPressed(new CopyableEvent());
                          table.setPlaceholder(new Label("no matching rows"));
                          var filteredData = allFilteredData.get(name);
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
                              filteredData.isEmpty() ? allData.get(name) : filteredData;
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
                        summary(allFilteredData.get(name).size(), allData.get(name).size())));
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
