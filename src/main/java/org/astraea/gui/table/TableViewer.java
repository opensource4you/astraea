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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import javafx.animation.PauseTransition;
import javafx.application.Platform;
import javafx.beans.property.ReadOnlyObjectWrapper;
import javafx.collections.ListChangeListener;
import javafx.geometry.Pos;
import javafx.geometry.Side;
import javafx.scene.Node;
import javafx.scene.control.Button;
import javafx.scene.control.ContextMenu;
import javafx.scene.control.Label;
import javafx.scene.control.MenuButton;
import javafx.scene.control.MenuItem;
import javafx.scene.control.ScrollPane;
import javafx.scene.control.SelectionMode;
import javafx.scene.control.SeparatorMenuItem;
import javafx.scene.control.Tab;
import javafx.scene.control.TabPane;
import javafx.scene.control.TableCell;
import javafx.scene.control.TableColumn;
import javafx.scene.control.TableView;
import javafx.scene.control.ToggleButton;
import javafx.scene.control.Tooltip;
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;
import javafx.scene.input.ContextMenuEvent;
import javafx.scene.input.KeyCode;
import javafx.scene.input.KeyCodeCombination;
import javafx.scene.input.KeyCombination;
import javafx.scene.input.KeyEvent;
import javafx.scene.input.MouseButton;
import javafx.scene.input.MouseEvent;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.StackPane;
import javafx.scene.layout.VBox;
import javafx.stage.FileChooser;
import javafx.util.Duration;
import org.astraea.common.DataSize;
import org.astraea.common.MapUtils;
import org.astraea.gui.Format;
import org.astraea.gui.Query;
import org.astraea.gui.Ui;
import org.kordamp.ikonli.feather.Feather;
import org.kordamp.ikonli.javafx.FontIcon;

/**
 * Show the rows by tables. Each row is a map, and the keys are the columns. The viewer keeps the
 * tables when the data is reloaded, so the sort, the width of columns and the hidden columns are
 * not lost.
 */
public interface TableViewer {

  Node node();

  /**
   * @return the field used to filter the data. It is empty if the query is disabled. The caller
   *     decides where to put it.
   */
  Optional<Node> queryNode();

  /**
   * @return the buttons to export and to rotate the table. The caller decides where to put it.
   */
  Node toolsNode();

  void data(Map<String, List<Map<String, Object>>> data);

  void tip(Map<String, String> tips);

  /**
   * @return the description of column, or empty if the column has no description
   */
  Optional<String> tip(String key);

  /**
   * @return the rows of current table which are matched by the filter
   */
  List<Map<String, Object>> filteredData();

  /**
   * @return the rows changed by the action. They are the selected rows. If users don't select any
   *     row, they are all rows matched by the filter.
   */
  List<Map<String, Object>> targetData();

  /**
   * @return the number of rows selected by users
   */
  int selectedCount();

  /**
   * @param editor called with the name of column and the rows to alter when users want to edit a
   *     cell. Users ask it by double-clicking the cell or by the menu of right click.
   */
  void editor(BiConsumer<String, List<Map<String, Object>>> editor);

  /**
   * @param listener called when the displayed rows or the selected rows get changed
   */
  void onChange(Runnable listener);

  /** replace the text of filter */
  void query(String text);

  void focusQuery();

  /**
   * add the buttons used to filter the rows quickly.
   *
   * @param filters the name of button and the query applied when the button is selected
   */
  void quickFilters(Map<String, String> filters);

  /**
   * @param note shown after the number of rows. For example, the time to load the data
   */
  void note(String note);

  /** save the current table to a csv file chosen by users */
  void export();

  String QUERY_TIP =
      """
      type any text to find the rows containing it.
      the following operators filter rows by column:
        topic=chia        the value equals to chia (wildcard is supported: topic=chia*)
        topic!=chia       the value does not equal to chia
        size>10GB         the value is bigger than 10GB (also >=, <, <=, ==)
        topic=            the value is empty
      conditions are combined by && and ||
      press UP/DOWN to reuse the previous filters, and ESC to clear\
      """;

  /**
   * @return true if the table has many columns but few rows. Such table is hard to read since users
   *     have to scroll it horizontally
   */
  private static boolean wide(List<Map<String, Object>> rows) {
    return rows.size() <= 5 && rows.stream().anyMatch(row -> row.size() > 15);
  }

  /**
   * @return the names of columns of rotated table. Each of them stands for a row of origin table
   */
  static List<String> rotatedNames(List<Map<String, Object>> rows) {
    if (rows.isEmpty()) return List.of();
    if (rows.size() == 1) return List.of("value");
    var first = rows.stream().flatMap(row -> row.keySet().stream()).findFirst().orElse("value");
    // the first column is the name of row, so it is used to name the new columns
    var names = rows.stream().map(row -> first + "=" + row.get(first)).toList();
    if (Set.copyOf(names).size() == names.size()) return names;
    var result = new ArrayList<String>();
    for (var index = 0; index != rows.size(); ++index) result.add("value " + index);
    return result;
  }

  /**
   * switch the rows and the columns. Each column of origin table becomes a row, and each row of
   * origin table becomes a column.
   */
  static List<Map<String, Object>> rotated(List<Map<String, Object>> rows) {
    var keys =
        rows.stream()
            .flatMap(row -> row.keySet().stream())
            .collect(Collectors.toCollection(LinkedHashSet::new));
    if (keys.isEmpty()) return rows;
    var names = rotatedNames(rows);
    return keys.stream()
        .map(
            key -> {
              var result = new LinkedHashMap<String, Object>();
              result.put("name", key);
              for (var index = 0; index != rows.size(); ++index) {
                var value = rows.get(index).get(key);
                result.put(names.get(index), value == null ? "" : value);
              }
              return (Map<String, Object>) result;
            })
        .toList();
  }

  /**
   * @return the width making both header and content readable
   */
  private static double width(String key, List<Map<String, Object>> rows) {
    var length =
        Math.max(
            key.length(),
            rows.stream()
                .limit(200)
                .map(row -> row.get(key))
                .filter(Objects::nonNull)
                .mapToInt(value -> Format.text(key, value).length())
                .max()
                .orElse(0));
    // the wide content must not take the whole table
    return Math.max(80, Math.min(length, 60) * 9 + 36);
  }

  private static void clipboard(String text) {
    var content = new ClipboardContent();
    content.putString(text);
    Clipboard.getSystemClipboard().setContent(content);
  }

  private static void fx(Runnable runnable) {
    if (Platform.isFxApplicationThread()) runnable.run();
    else Platform.runLater(runnable);
  }

  static TableViewer disableQuery() {
    return new Viewer(false);
  }

  static TableViewer of() {
    return new Viewer(true);
  }

  final class Viewer implements TableViewer {

    private static final KeyCombination COPY =
        new KeyCodeCombination(KeyCode.C, KeyCombination.SHORTCUT_DOWN);
    private static final KeyCombination COPY_ALL =
        new KeyCodeCombination(KeyCode.C, KeyCombination.SHORTCUT_DOWN, KeyCombination.SHIFT_DOWN);

    private static final List<String> TONES =
        List.of("cell-true", "cell-false", "cell-success", "cell-warning", "cell-danger");

    /** a table and its state */
    private final class Sheet {
      private final String name;
      private final TableView<Map<String, Object>> table = new TableView<>();
      private final Tab tab;
      private List<String> keys = List.of();
      // the column clicked most recently
      private String lastKey = null;

      private Sheet(String name) {
        this.name = name;
        this.tab = new Tab(name);
        this.tab.setClosable(false);
      }
    }

    private final class ValueCell extends TableCell<Map<String, Object>, Object> {
      private final Sheet sheet;
      private final String key;

      private ValueCell(Sheet sheet, String key) {
        this.sheet = sheet;
        this.key = key;
        addEventFilter(
            MouseEvent.MOUSE_PRESSED,
            event -> {
              if (!isEmpty()) sheet.lastKey = key;
            });
        setOnMouseClicked(
            event -> {
              if (isEmpty()
                  || event.getButton() != MouseButton.PRIMARY
                  || event.getClickCount() != 2) return;
              var row = getTableRow() == null ? null : getTableRow().getItem();
              if (row == null) return;
              if (editor != null) edit(sheet, key, List.of(row));
              else showDetails(row);
            });
      }

      @Override
      protected void updateItem(Object item, boolean empty) {
        super.updateItem(item, empty);
        getStyleClass().removeAll(TONES);
        if (empty || item == null) {
          setText(null);
          setTooltip(null);
          return;
        }
        var text = Format.text(key, item);
        setText(text);
        // the identifiers are names rather than quantities, so they are aligned like the text
        setAlignment(
            Format.numeric(item) && !Format.identifier(key) ? Pos.CENTER_RIGHT : Pos.CENTER_LEFT);
        var tone = Format.tone(key, item);
        if (!tone.isEmpty()) getStyleClass().add("cell-" + tone);
        var tip = tips.get(key);
        // creating the tooltip for all cells is expensive
        if (item instanceof LocalDateTime time)
          setTooltip(new Tooltip(Format.relative(time, LocalDateTime.now())));
        else if (tip != null && !tip.isBlank()) setTooltip(wrapped(tip));
        else if (text.length() > 30) setTooltip(wrapped(text));
        else setTooltip(null);
      }
    }

    private static Tooltip wrapped(String text) {
      var tip = new Tooltip(text.length() > 1200 ? text.substring(0, 1200) + " ..." : text);
      tip.setMaxWidth(520);
      tip.setWrapText(true);
      return tip;
    }

    private final boolean enableQuery;
    private final CustomTextField queryField = new CustomTextField();
    private final Tooltip queryTip = new Tooltip(QUERY_TIP);
    private final HBox chips = new HBox(6);
    private final HBox queryBox = new HBox(8);
    private final Label summary = new Label();
    private final ToggleButton rotateButton = new ToggleButton("transpose");
    private final MenuButton exportButton = new MenuButton("export");
    private final HBox tools = new HBox(8, rotateButton, exportButton);
    private final BorderPane pane = new BorderPane();
    private final StackPane center = new StackPane();
    private final TabPane tabPane = new TabPane();
    private final VBox drawerContent = new VBox(12);
    private final Label drawerTitle = new Label("details");
    private final VBox drawer = new VBox();
    private final Map<String, Sheet> sheets = new LinkedHashMap<>();
    private final Map<ToggleButton, String> quickQueries = new LinkedHashMap<>();
    private final List<Runnable> listeners = new CopyOnWriteArrayList<>();
    private final List<String> history = new ArrayList<>();
    private int historyIndex = -1;

    private volatile Map<String, List<Map<String, Object>>> allData = Map.of();
    // the rows of origin tables which are matched by the filter
    private Map<String, List<Map<String, Object>>> allFilteredData = Map.of();
    // the data shown by tables. It is different from the origin data if the table is rotated
    private Map<String, List<Map<String, Object>>> displaySource = Map.of();
    private Map<String, List<Map<String, Object>>> displayData = Map.of();
    // null means the wide table gets rotated automatically
    private Boolean rotation = null;
    private boolean rotated = false;
    private volatile Map<String, String> tips = Map.of();
    private Query validQuery = Query.ALL;
    private volatile BiConsumer<String, List<Map<String, Object>>> editor = null;
    private volatile String note = "";
    private Map<String, Object> detailsRow = null;

    private Viewer(boolean enableQuery) {
      this.enableQuery = enableQuery;
      // ---------------------------------[filter]---------------------------------//
      queryField.setPromptText("filter by any text, or by column like topic=chia && size>10GB");
      queryField.setTooltip(queryTip);
      queryField.getStyleClass().add("query-field");
      var clear = new Label("\u00d7");
      clear.getStyleClass().add("query-clear");
      clear.setOnMouseClicked(ignored -> queryField.clear());
      clear.visibleProperty().bind(queryField.textProperty().isNotEmpty());
      var help = new Label("?");
      help.getStyleClass().add("query-help");
      help.setTooltip(new Tooltip("show the examples of filter"));
      help.setOnMouseClicked(
          event -> {
            var menu = new ContextMenu();
            menu.getItems().setAll(examples());
            menu.show(help, Side.BOTTOM, 0, 4);
          });
      var right = new HBox(2, clear, help);
      right.setAlignment(Pos.CENTER);
      queryField.setLeft(new FontIcon(Feather.SEARCH));
      queryField.setRight(right);
      // filter the data when users stop typing
      var pause = new PauseTransition(Duration.millis(200));
      pause.setOnFinished(ignored -> render());
      queryField.textProperty().addListener((o, previous, now) -> pause.playFromStart());
      queryField.addEventFilter(
          KeyEvent.KEY_PRESSED,
          event -> {
            switch (event.getCode()) {
              case ESCAPE -> {
                if (!text().isEmpty()) {
                  queryField.clear();
                  event.consume();
                }
              }
              case ENTER -> remember();
              case UP -> {
                recall(1);
                event.consume();
              }
              case DOWN -> {
                recall(-1);
                event.consume();
              }
              default -> {}
            }
          });
      queryField
          .focusedProperty()
          .addListener(
              (o, previous, focused) -> {
                if (!focused) remember();
              });
      chips.setAlignment(Pos.CENTER_LEFT);
      queryBox.setAlignment(Pos.CENTER_LEFT);
      HBox.setHgrow(queryField, Priority.ALWAYS);
      if (enableQuery) queryBox.getChildren().add(queryField);
      queryBox.getChildren().add(chips);

      // ---------------------------------[tools]---------------------------------//
      rotateButton.setGraphic(new FontIcon(Feather.ROTATE_CW));
      rotateButton.getStyleClass().addAll("flat", "tool-button");
      rotateButton.setMinWidth(Region.USE_PREF_SIZE);
      exportButton.setMinWidth(Region.USE_PREF_SIZE);
      rotateButton.setTooltip(
          new Tooltip(
              "switch the rows and the columns of table.\n"
                  + "It is useful to the table having many columns, like the configs"));
      rotateButton.setOnAction(
          ignored -> {
            rotation = !rotated;
            render();
          });
      exportButton.setGraphic(new FontIcon(Feather.DOWNLOAD));
      exportButton.getStyleClass().addAll("flat", "tool-button");
      exportButton.setTooltip(new Tooltip("save or copy the rows shown by the table"));
      var saveCsv = new MenuItem("save as CSV ...");
      saveCsv.setOnAction(ignored -> save("csv"));
      var saveJson = new MenuItem("save as JSON ...");
      saveJson.setOnAction(ignored -> save("json"));
      var copyCsv = new MenuItem("copy as CSV");
      copyCsv.setOnAction(ignored -> copyAll("csv"));
      var copyJson = new MenuItem("copy as JSON");
      copyJson.setOnAction(ignored -> copyAll("json"));
      exportButton.getItems().setAll(saveCsv, saveJson, new SeparatorMenuItem(), copyCsv, copyJson);
      tools.setAlignment(Pos.CENTER_RIGHT);

      // ---------------------------------[tables]---------------------------------//
      tabPane.setSide(Side.BOTTOM);
      tabPane.setTabClosingPolicy(TabPane.TabClosingPolicy.UNAVAILABLE);
      tabPane.getStyleClass().add("sheet-tabs");
      tabPane
          .getSelectionModel()
          .selectedItemProperty()
          .addListener(
              (o, previous, now) -> {
                hideDetails();
                updateSummary();
                fire();
              });
      summary.getStyleClass().add("total-label");
      var bottom = new HBox(summary);
      bottom.setAlignment(Pos.CENTER_LEFT);
      bottom.getStyleClass().add("table-footer");

      // ---------------------------------[details]---------------------------------//
      drawerTitle.getStyleClass().add("drawer-title");
      var close = new Button();
      close.setGraphic(new FontIcon(Feather.X));
      close.getStyleClass().addAll("flat", "button-icon");
      close.setOnAction(ignored -> hideDetails());
      var spacer = new Region();
      HBox.setHgrow(spacer, Priority.ALWAYS);
      var header = new HBox(8, drawerTitle, spacer, close);
      header.setAlignment(Pos.CENTER_LEFT);
      var scroll = new ScrollPane(drawerContent);
      scroll.setFitToWidth(true);
      scroll.setHbarPolicy(ScrollPane.ScrollBarPolicy.NEVER);
      scroll.getStyleClass().add("drawer-scroll");
      VBox.setVgrow(scroll, Priority.ALWAYS);
      drawer.getChildren().setAll(header, scroll);
      drawer.getStyleClass().add("drawer");
      drawer.setPrefWidth(380);
      drawer.setMinWidth(280);

      center.getStyleClass().add("table-card");
      pane.setCenter(center);
      pane.setBottom(bottom);
    }

    // ---------------------------------[filter]---------------------------------//

    private String text() {
      return queryField.getText() == null ? "" : queryField.getText().trim();
    }

    /** add the current filter to the history */
    private void remember() {
      var text = text();
      historyIndex = -1;
      if (text.isEmpty()) return;
      try {
        Query.of(text);
      } catch (RuntimeException e) {
        // the broken filter is useless
        return;
      }
      history.remove(text);
      history.add(0, text);
      if (history.size() > 30) history.remove(history.size() - 1);
    }

    private void recall(int delta) {
      if (history.isEmpty()) return;
      historyIndex = Math.max(-1, Math.min(history.size() - 1, historyIndex + delta));
      queryField.setText(historyIndex < 0 ? "" : history.get(historyIndex));
      queryField.end();
    }

    /**
     * @return the filters built from the columns of current table, so users can learn the syntax by
     *     their own data
     */
    private List<MenuItem> examples() {
      var items = new ArrayList<MenuItem>();
      var title = new MenuItem("click an example to use it. Combine them by && and ||");
      title.setDisable(true);
      items.add(title);
      var sheet = current();
      var rows =
          sheet == null ? List.<Map<String, Object>>of() : List.copyOf(sheet.table.getItems());
      var examples = new LinkedHashSet<String>();
      if (!rows.isEmpty()) {
        var row = rows.get(0);
        row.forEach(
            (key, value) -> {
              if (examples.size() >= 6 || value == null) return;
              if (value instanceof Boolean flag) examples.add(key + "=" + flag);
              else if (value instanceof DataSize) examples.add(key + ">=" + value);
              else if (value instanceof Number) examples.add(key + ">=" + value);
              else if (value instanceof String text && !text.isBlank() && text.length() <= 30) {
                examples.add(key + "=" + text);
                if (text.length() > 3) examples.add(key + "=" + text.substring(0, 3) + "*");
              }
            });
        row.keySet().stream().findFirst().ifPresent(key -> examples.add(key + "!="));
      }
      if (examples.isEmpty())
        examples.addAll(List.of("topic=chia*", "size>10GB", "internal=false"));
      examples.forEach(
          example -> {
            var item = new MenuItem(example);
            item.setOnAction(ignored -> query(example));
            items.add(item);
          });
      return items;
    }

    private Query effectiveQuery() {
      var parts = new ArrayList<String>();
      if (enableQuery && !text().isEmpty()) parts.add(text());
      quickQueries.forEach(
          (button, query) -> {
            if (button.isSelected()) parts.add(query);
          });
      return parts.isEmpty() ? Query.ALL : Query.of(String.join(" && ", parts));
    }

    private void queryError(String error) {
      queryField.getStyleClass().remove("query-error");
      if (error == null) {
        queryTip.setText(QUERY_TIP);
        return;
      }
      queryField.getStyleClass().add("query-error");
      queryTip.setText(error + "\n\n" + QUERY_TIP);
    }

    // ---------------------------------[data]---------------------------------//

    private boolean rotate(List<Map<String, Object>> rows) {
      var current = rotation;
      return current == null ? wide(rows) : current;
    }

    private static <V> Map<String, V> map(
        Map<String, List<Map<String, Object>>> data,
        java.util.function.Function<Map.Entry<String, List<Map<String, Object>>>, V> function) {
      return data.entrySet().stream()
          .collect(MapUtils.toLinkedHashMap(Map.Entry::getKey, function));
    }

    private void update(Query query) {
      var data = allData;
      rotated = data.values().stream().anyMatch(this::rotate);
      displaySource = map(data, e -> rotate(e.getValue()) ? rotated(e.getValue()) : e.getValue());
      displayData = map(displaySource, e -> filter(e.getValue(), query));
      // the action is applied to the origin rows, and the rotated table can't filter them
      allFilteredData =
          map(data, e -> rotate(e.getValue()) ? e.getValue() : displayData.get(e.getKey()));
    }

    /**
     * @return the rows matched by the query. The columns used by the query are moved to the head,
     *     so users see them without scrolling.
     */
    private static List<Map<String, Object>> filter(List<Map<String, Object>> rows, Query query) {
      return rows.stream()
          .filter(query::required)
          .map(
              item -> {
                var requiredKeys = new LinkedHashSet<String>();
                item.keySet().stream().findFirst().ifPresent(requiredKeys::add);
                item.keySet().stream().filter(query::required).forEach(requiredKeys::add);
                requiredKeys.addAll(item.keySet());
                return (Map<String, Object>)
                    requiredKeys.stream().collect(MapUtils.toLinkedHashMap(k -> k, item::get));
              })
          .toList();
    }

    private static List<String> keys(List<Map<String, Object>> rows) {
      return List.copyOf(
          rows.stream()
              .map(Map::keySet)
              .sorted(Comparator.comparingInt((Set<String> o) -> o.size()).reversed())
              .flatMap(Collection::stream)
              .collect(Collectors.toCollection(LinkedHashSet::new)));
    }

    /** show the latest data. It must be called by the UI thread */
    private void render() {
      String error = null;
      try {
        var query = effectiveQuery();
        update(query);
        validQuery = query;
      } catch (RuntimeException e) {
        // the filter is incomplete, so the previous one is still used
        update(validQuery);
        error = e.getMessage() == null ? e.toString() : e.getMessage();
      }
      queryError(error);
      if (!List.copyOf(sheets.keySet()).equals(List.copyOf(displayData.keySet()))) rebuild();
      sheets
          .values()
          .forEach(
              sheet -> {
                var rows = displayData.getOrDefault(sheet.name, List.of());
                // keep the columns even if no row matches
                var source =
                    rows.isEmpty() ? displaySource.getOrDefault(sheet.name, List.of()) : rows;
                columns(sheet, keys(source), source);
                sheet.table.getItems().setAll(rows);
                sheet.table.sort();
              });
      rotateButton.setSelected(rotated);
      if (detailsRow != null && drawer.getParent() != null) hideDetails();
      updateSummary();
      fire();
    }

    /** create the tables for the new data, and keep the existent tables. */
    private void rebuild() {
      var selected = current();
      var ordered = new LinkedHashMap<String, Sheet>();
      displayData
          .keySet()
          .forEach(
              name -> ordered.put(name, sheets.containsKey(name) ? sheets.get(name) : sheet(name)));
      sheets.clear();
      sheets.putAll(ordered);
      center.getChildren().clear();
      if (sheets.isEmpty()) return;
      if (sheets.size() == 1) {
        var sheet = sheets.values().iterator().next();
        tabPane.getTabs().clear();
        sheet.tab.setContent(null);
        center.getChildren().setAll(sheet.table);
        return;
      }
      sheets.values().forEach(sheet -> sheet.tab.setContent(sheet.table));
      tabPane.getTabs().setAll(sheets.values().stream().map(sheet -> sheet.tab).toList());
      if (selected != null && sheets.containsKey(selected.name))
        tabPane.getSelectionModel().select(sheets.get(selected.name).tab);
      center.getChildren().setAll(tabPane);
    }

    private Sheet sheet(String name) {
      var sheet = new Sheet(name);
      var table = sheet.table;
      table.getSelectionModel().setSelectionMode(SelectionMode.MULTIPLE);
      // users can hide the columns by the menu
      table.setTableMenuButtonVisible(true);
      // the styles defined by AtlantaFX
      table.getStyleClass().addAll("striped", "dense");
      var message = new Label("no rows match the filter");
      message.getStyleClass().add("text-muted");
      var reset = new Button("clear filter");
      reset.getStyleClass().add("flat");
      reset.setOnAction(
          ignored -> {
            quickQueries.keySet().forEach(button -> button.setSelected(false));
            queryField.clear();
            render();
          });
      var placeholder = new VBox(8, message, reset);
      placeholder.setAlignment(Pos.CENTER);
      table.setPlaceholder(placeholder);
      table
          .getSelectionModel()
          .getSelectedItems()
          .addListener(
              (ListChangeListener<Map<String, Object>>)
                  change -> {
                    if (drawer.getParent() != null) {
                      var row = table.getSelectionModel().getSelectedItem();
                      if (row != null) showDetails(row);
                    }
                    updateSummary();
                    fire();
                  });
      table.addEventFilter(KeyEvent.KEY_PRESSED, event -> pressed(sheet, event));
      var menu = new ContextMenu(new MenuItem("details"));
      table.setContextMenu(menu);
      // the items depend on the chosen cell, so they are created before showing the menu
      table.addEventFilter(
          ContextMenuEvent.CONTEXT_MENU_REQUESTED, event -> menu.getItems().setAll(menu(sheet)));
      return sheet;
    }

    private TableColumn<Map<String, Object>, Object> column(Sheet sheet, String key, double width) {
      var column = new TableColumn<Map<String, Object>, Object>(key);
      column.setPrefWidth(width);
      column.setCellValueFactory(
          param -> {
            var value = param.getValue().get(key);
            return new ReadOnlyObjectWrapper<>(value == null ? "" : value);
          });
      // the values are sorted by their meaning instead of their text
      column.setComparator(Format::compare);
      column.setCellFactory(ignored -> new ValueCell(sheet, key));
      return column;
    }

    /** replace the columns if they are changed. The state of columns is kept. */
    private void columns(Sheet sheet, List<String> keys, List<Map<String, Object>> rows) {
      if (keys.equals(sheet.keys)) return;
      var table = sheet.table;
      var first = sheet.keys.isEmpty();
      var widths = new HashMap<String, Double>();
      var hidden = new HashSet<String>();
      table
          .getColumns()
          .forEach(
              column -> {
                widths.put(
                    column.getText(),
                    column.getWidth() > 0 ? column.getWidth() : column.getPrefWidth());
                if (!column.isVisible()) hidden.add(column.getText());
              });
      var sorts =
          table.getSortOrder().stream()
              .map(column -> Map.entry(column.getText(), column.getSortType()))
              .toList();
      var columns =
          keys.stream()
              .map(
                  key -> {
                    var column = column(sheet, key, widths.getOrDefault(key, width(key, rows)));
                    column.setVisible(!hidden.contains(key));
                    return column;
                  })
              .toList();
      table.getSortOrder().clear();
      table.getColumns().setAll(columns);
      // few columns can share the width to avoid horizontal scrolling
      table.setColumnResizePolicy(
          columns.size() <= 8
              ? TableView.CONSTRAINED_RESIZE_POLICY_FLEX_LAST_COLUMN
              : TableView.UNCONSTRAINED_RESIZE_POLICY);
      sorts.forEach(
          sort ->
              columns.stream()
                  .filter(column -> column.getText().equals(sort.getKey()))
                  .findFirst()
                  .ifPresent(
                      column -> {
                        column.setSortType(sort.getValue());
                        table.getSortOrder().add(column);
                      }));
      // the rows are sorted by the first column by default
      if (first && !columns.isEmpty()) table.getSortOrder().add(columns.get(0));
      sheet.keys = keys;
    }

    private Sheet current() {
      if (sheets.isEmpty()) return null;
      if (sheets.size() == 1) return sheets.values().iterator().next();
      var tab = tabPane.getSelectionModel().getSelectedItem();
      return sheets.values().stream().filter(sheet -> sheet.tab == tab).findFirst().orElse(null);
    }

    private boolean isRotated(Sheet sheet) {
      var rows = allData.get(sheet.name);
      return rows != null && rotate(rows);
    }

    private List<Map<String, Object>> selected(Sheet sheet) {
      return sheet.table.getSelectionModel().getSelectedItems().stream()
          .filter(Objects::nonNull)
          .toList();
    }

    private void updateSummary() {
      var sheet = current();
      if (sheet == null) {
        summary.setText("");
        return;
      }
      var shown = displayData.getOrDefault(sheet.name, List.of()).size();
      var total = displaySource.getOrDefault(sheet.name, List.of()).size();
      var text =
          shown == total
              ? Format.plural(total, "row")
              : shown + " of " + Format.plural(total, "row") + " (filtered)";
      var selected = selected(sheet).size();
      if (selected > 0) text += "  \u00b7  " + selected + " selected";
      if (!note.isEmpty()) text += "  \u00b7  " + note;
      summary.setText(text);
    }

    private void fire() {
      listeners.forEach(Runnable::run);
    }

    // ---------------------------------[actions]---------------------------------//

    /**
     * find the origin column and the origin rows of chosen cell, and then pass them to the editor
     */
    private void edit(Sheet sheet, String key, List<Map<String, Object>> rows) {
      var current = editor;
      if (current == null || key == null || rows.isEmpty()) return;
      if (!isRotated(sheet)) {
        current.accept(key, rows);
        return;
      }
      // each row of rotated table is a column of origin table, and each column of rotated table is
      // a row of origin table
      var origin = allData.getOrDefault(sheet.name, List.of());
      var name = rows.get(0).get("name");
      if (name == null) return;
      var index = rotatedNames(origin).indexOf(key);
      current.accept(name.toString(), index < 0 ? origin : List.of(origin.get(index)));
    }

    private void pressed(Sheet sheet, KeyEvent event) {
      var rows = selected(sheet);
      if (COPY_ALL.match(event)) {
        copyAll("csv");
        event.consume();
      } else if (COPY.match(event)) {
        if (rows.size() == 1 && sheet.lastKey != null)
          clipboard(Format.raw(rows.get(0).get(sheet.lastKey)));
        else if (!rows.isEmpty()) clipboard(Format.csv(rows));
        event.consume();
      } else if (event.getCode() == KeyCode.SPACE && !rows.isEmpty()) {
        if (drawer.getParent() != null) hideDetails();
        else showDetails(rows.get(0));
        event.consume();
      } else if (event.getCode() == KeyCode.ENTER && !rows.isEmpty()) {
        if (editor != null && sheet.lastKey != null) edit(sheet, sheet.lastKey, rows);
        else showDetails(rows.get(0));
        event.consume();
      } else if (event.getCode() == KeyCode.ESCAPE) {
        if (drawer.getParent() != null) {
          hideDetails();
          event.consume();
        } else if (!rows.isEmpty()) {
          sheet.table.getSelectionModel().clearSelection();
          event.consume();
        }
      }
    }

    private static MenuItem item(String text, Runnable action) {
      var item = new MenuItem(text);
      item.setOnAction(ignored -> action.run());
      return item;
    }

    private static String shorten(String text) {
      return text.length() > 40 ? text.substring(0, 40) + "..." : text;
    }

    /**
     * @return the items of menu for the chosen rows and the chosen column
     */
    private List<MenuItem> menu(Sheet sheet) {
      var items = new ArrayList<MenuItem>();
      var rows = selected(sheet);
      var key = sheet.lastKey;
      if (rows.isEmpty()) {
        items.add(item("copy all rows as CSV", () -> copyAll("csv")));
        return items;
      }
      var row = rows.get(0);
      var value = key == null ? null : row.get(key);
      var text = Format.raw(value);
      items.add(item("details", () -> showDetails(row)));
      if (editor != null && key != null)
        items.add(
            item(
                rows.size() == 1 ? "alter ..." : "alter " + rows.size() + " rows ...",
                () -> edit(sheet, key, rows)));
      items.add(new SeparatorMenuItem());
      if (key != null) items.add(item("copy cell", () -> clipboard(text)));
      items.add(
          item(
              rows.size() == 1 ? "copy row as JSON" : "copy " + rows.size() + " rows as JSON",
              () -> clipboard(Format.prettyJson(rows.size() == 1 ? row : rows))));
      if (key != null) items.add(item("copy column name", () -> clipboard(key)));
      if (enableQuery && key != null) {
        items.add(new SeparatorMenuItem());
        if (!text.isBlank() && !text.contains("\n") && text.length() <= 80) {
          items.add(
              item("filter: " + key + "=" + shorten(text), () -> appendQuery(key + "=" + text)));
          items.add(
              item("exclude: " + key + "!=" + shorten(text), () -> appendQuery(key + "!=" + text)));
        }
        items.add(
            item(
                "filter on column \"" + key + "\" ...",
                () -> {
                  query(text().isEmpty() ? key + "=" : text() + " && " + key + "=");
                  focusQuery();
                }));
      }
      var links = links(sheet, row);
      if (!links.isEmpty()) {
        items.add(new SeparatorMenuItem());
        items.addAll(links);
      }
      if (text.startsWith("http://") || text.startsWith("https://")) {
        items.add(new SeparatorMenuItem());
        items.add(item("open in browser", () -> Ui.browse(text)));
      }
      return items;
    }

    /**
     * @return the items to open other pages showing the same topic, group or broker
     */
    private List<MenuItem> links(Sheet sheet, Map<String, Object> row) {
      var items = new ArrayList<MenuItem>();
      if (isRotated(sheet)) return items;
      var topic = Format.raw(row.get("topic"));
      if (!topic.isBlank()) {
        var query = "topic=" + topic;
        var name = shorten(topic);
        items.add(
            item("partitions of " + name, () -> Ui.navigator().open("topic", "partitions", query)));
        items.add(
            item("replicas of " + name, () -> Ui.navigator().open("topic", "replicas", query)));
        items.add(item("configs of " + name, () -> Ui.navigator().open("topic", "configs", query)));
        items.add(
            item("consumers of " + name, () -> Ui.navigator().open("client", "consumers", query)));
        items.add(
            item("producers of " + name, () -> Ui.navigator().open("client", "producers", query)));
      }
      var group = Format.raw(row.get("group"));
      if (!group.isBlank())
        items.add(
            item(
                "consumers of group " + shorten(group),
                () -> Ui.navigator().open("client", "consumers", "group=" + group)));
      var broker =
          Format.raw(row.containsKey("broker id") ? row.get("broker id") : row.get("broker"));
      if (!broker.isBlank()) {
        items.add(
            item(
                "replicas on broker " + broker,
                () -> Ui.navigator().open("topic", "replicas", "broker=" + broker)));
        items.add(
            item(
                "folders of broker " + broker,
                () -> Ui.navigator().open("broker", "folders", "broker id=" + broker)));
      }
      return items;
    }

    private void appendQuery(String condition) {
      query(text().isEmpty() ? condition : text() + " && " + condition);
    }

    /**
     * @return the rows shown by the current table. The order is the order seen by users
     */
    private List<Map<String, Object>> shown() {
      var sheet = current();
      return sheet == null ? List.of() : List.copyOf(sheet.table.getItems());
    }

    private void copyAll(String format) {
      var rows = shown();
      if (rows.isEmpty()) return;
      clipboard(format.equals("json") ? Format.prettyJson(rows) : Format.csv(rows));
      Ui.notifier().info("copied " + Format.plural(rows.size(), "row") + " to the clipboard");
    }

    private void save(String format) {
      var sheet = current();
      var rows = shown();
      if (sheet == null || rows.isEmpty() || pane.getScene() == null) return;
      var chooser = new FileChooser();
      chooser.setTitle("save the table");
      chooser.setInitialFileName(sheet.name.replaceAll("[^a-zA-Z0-9_-]", "_") + "." + format);
      var file = chooser.showSaveDialog(pane.getScene().getWindow());
      if (file == null) return;
      try {
        Files.writeString(
            file.toPath(),
            format.equals("json") ? Format.prettyJson(rows) : Format.csv(rows),
            StandardCharsets.UTF_8);
        Ui.notifier().success("saved " + Format.plural(rows.size(), "row") + " to " + file);
      } catch (Exception e) {
        Ui.notifier().error("failed to save " + file, e);
      }
    }

    // ---------------------------------[details]---------------------------------//

    private void showDetails(Map<String, Object> row) {
      detailsRow = row;
      var sheet = current();
      drawerTitle.setText(
          row.entrySet().stream()
              .findFirst()
              .map(e -> shorten(e.getKey() + ": " + Format.raw(e.getValue())))
              .orElse("details"));
      drawerContent.getChildren().clear();
      row.forEach(
          (key, value) -> {
            var name = new Label(key);
            name.getStyleClass().add("drawer-key");
            var copy = new Button();
            copy.setGraphic(new FontIcon(Feather.COPY));
            copy.getStyleClass().addAll("flat", "button-icon", "small");
            copy.setTooltip(new Tooltip("copy the value"));
            copy.setOnAction(ignored -> clipboard(Format.raw(value)));
            var spacer = new Region();
            HBox.setHgrow(spacer, Priority.ALWAYS);
            var head = new HBox(4, name, spacer, copy);
            head.setAlignment(Pos.CENTER_LEFT);
            var raw = Format.raw(value);
            var json = value instanceof String ? Format.tryPretty(raw) : Optional.<String>empty();
            var content = new Label(json.orElse(raw.isEmpty() ? "-" : Format.text(key, value)));
            content.setWrapText(true);
            content.getStyleClass().add("drawer-value");
            if (json.isPresent()) content.getStyleClass().add("mono");
            if (raw.isEmpty()) content.getStyleClass().add("text-muted");
            var tone = Format.tone(key, value);
            if (!tone.isEmpty()) content.getStyleClass().add("cell-" + tone);
            var entry = new VBox(2, head, content);
            if (sheet != null) {
              var tip = tips.get(isRotated(sheet) && key.equals("name") ? raw : key);
              if (tip != null && !tip.isBlank()) {
                var description = new Label(tip);
                description.setWrapText(true);
                description.getStyleClass().addAll("text-muted", "text-small");
                entry.getChildren().add(description);
              }
            }
            drawerContent.getChildren().add(entry);
          });
      if (drawer.getParent() == null) pane.setRight(drawer);
    }

    private void hideDetails() {
      detailsRow = null;
      pane.setRight(null);
    }

    // ---------------------------------[api]---------------------------------//

    @Override
    public Node node() {
      return pane;
    }

    @Override
    public Optional<Node> queryNode() {
      return enableQuery || !quickQueries.isEmpty() ? Optional.of(queryBox) : Optional.empty();
    }

    @Override
    public Node toolsNode() {
      return tools;
    }

    @Override
    public void data(Map<String, List<Map<String, Object>>> data) {
      this.allData = data;
      this.note = "updated at " + LocalTime.now().truncatedTo(ChronoUnit.SECONDS);
      fx(this::render);
    }

    @Override
    public void editor(BiConsumer<String, List<Map<String, Object>>> editor) {
      this.editor = editor;
    }

    @Override
    public void tip(Map<String, String> tips) {
      this.tips = tips == null ? Map.of() : tips;
    }

    @Override
    public Optional<String> tip(String key) {
      return Optional.ofNullable(tips.get(key)).filter(tip -> !tip.isBlank());
    }

    @Override
    public List<Map<String, Object>> filteredData() {
      var sheet = current();
      if (sheet == null) return List.of();
      var rows = allFilteredData.get(sheet.name);
      return rows == null ? List.of() : rows;
    }

    @Override
    public List<Map<String, Object>> targetData() {
      var sheet = current();
      if (sheet == null) return List.of();
      if (isRotated(sheet)) return filteredData();
      var rows = selected(sheet);
      return rows.isEmpty() ? filteredData() : rows;
    }

    @Override
    public int selectedCount() {
      var sheet = current();
      return sheet == null || isRotated(sheet) ? 0 : selected(sheet).size();
    }

    @Override
    public void onChange(Runnable listener) {
      listeners.add(listener);
    }

    @Override
    public void query(String text) {
      fx(
          () -> {
            queryField.setText(text == null ? "" : text);
            queryField.end();
            render();
          });
    }

    @Override
    public void focusQuery() {
      fx(
          () -> {
            queryField.requestFocus();
            queryField.end();
          });
    }

    @Override
    public void quickFilters(Map<String, String> filters) {
      quickQueries.clear();
      chips.getChildren().clear();
      filters.forEach(
          (name, query) -> {
            var button = new ToggleButton(name);
            button.getStyleClass().add("chip");
            // the filter gets narrow instead of cutting the names of buttons
            button.setMinWidth(Region.USE_PREF_SIZE);
            button.setTooltip(new Tooltip("filter: " + query));
            button.setOnAction(ignored -> render());
            quickQueries.put(button, query);
            chips.getChildren().add(button);
          });
    }

    @Override
    public void note(String note) {
      this.note = note == null ? "" : note;
      fx(this::updateSummary);
    }

    @Override
    public void export() {
      fx(() -> save("csv"));
    }
  }
}
