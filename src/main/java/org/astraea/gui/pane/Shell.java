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

import atlantafx.base.theme.PrimerDark;
import atlantafx.base.theme.PrimerLight;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import javafx.animation.Animation;
import javafx.animation.KeyFrame;
import javafx.animation.PauseTransition;
import javafx.animation.Timeline;
import javafx.application.Application;
import javafx.application.Platform;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.Parent;
import javafx.scene.Scene;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonType;
import javafx.scene.control.ContentDisplay;
import javafx.scene.control.Dialog;
import javafx.scene.control.Label;
import javafx.scene.control.ListCell;
import javafx.scene.control.ListView;
import javafx.scene.control.TextArea;
import javafx.scene.control.TextField;
import javafx.scene.control.TextInputControl;
import javafx.scene.control.ToggleButton;
import javafx.scene.control.ToggleGroup;
import javafx.scene.control.Tooltip;
import javafx.scene.image.Image;
import javafx.scene.image.ImageView;
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;
import javafx.scene.input.KeyCode;
import javafx.scene.input.KeyCodeCombination;
import javafx.scene.input.KeyCombination;
import javafx.scene.input.KeyEvent;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.GridPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.StackPane;
import javafx.scene.layout.VBox;
import javafx.util.Duration;
import org.astraea.common.VersionUtils;
import org.astraea.gui.Context;
import org.astraea.gui.Format;
import org.astraea.gui.Preferences;
import org.astraea.gui.Ui;
import org.kordamp.ikonli.Ikon;
import org.kordamp.ikonli.feather.Feather;
import org.kordamp.ikonli.javafx.FontIcon;

/**
 * The main window. <br>
 * -----------[header]----------- <br>
 * the title of page, the entry of command palette, the connection and the tools <br>
 * -----------[sidebar | page]----------- <br>
 * the navigation is on the left side, and the selected page is shown <br>
 * -----------[footer]----------- <br>
 * the connection, the latest message and the running requests <br>
 * <br>
 * The notifications, the history of messages and the command palette are shown over the page.
 */
public final class Shell {

  /**
   * @param key the identifier used by {@link Ui.Navigator}
   * @param title shown to users
   * @param description the purpose of page
   * @param group the pages having same group are listed together
   */
  public record Page(
      String key, String title, String description, Ikon icon, String group, Node node) {}

  /** a message kept by the history */
  private record Entry(LocalTime time, String level, String page, String message, String details) {}

  private record Command(String title, String hint, Runnable action) {}

  public static final double DEFAULT_FONT_SIZE = 14;

  private static final String DARK = "dark";
  private static final String LIGHT = "light";

  public static Shell of(Context context, List<Page> pages) {
    if (pages.isEmpty()) throw new IllegalArgumentException("empty node!!!");
    return new Shell(context, pages);
  }

  private final Context context;
  private final Preferences preferences = Ui.preferences();
  private final Map<String, Page> pages = new LinkedHashMap<>();
  private final Map<String, ToggleButton> items = new LinkedHashMap<>();
  private final Map<String, Label> badges = new LinkedHashMap<>();
  private final List<Node> collapsible = new ArrayList<>();

  private final StackPane root = new StackPane();
  private final BorderPane frame = new BorderPane();
  private final BorderPane main = new BorderPane();
  private final VBox sidebar = new VBox();
  private final Label title = new Label();
  private final Label description = new Label();
  private final Button connection = new Button();
  private final Button themeButton = new Button();
  private final Label footerConnection = new Label();
  private final Label footerMessage = new Label();
  private final Label footerRequests = new Label();

  // ---------------------------------[overlays]---------------------------------//
  private final VBox toasts = new VBox(8);
  private final ObservableList<Entry> entries = FXCollections.observableArrayList();
  private final VBox logDrawer = new VBox(8);
  private final StackPane paletteLayer = new StackPane();
  private final TextField paletteField = new TextField();
  private final ListView<Command> paletteList = new ListView<>();

  // ---------------------------------[state]---------------------------------//
  private final List<String> history = new ArrayList<>();
  private int historyIndex = -1;
  private String current = null;
  private boolean collapsed;
  private String theme;
  private double fontSize;
  private Consumer<String> titleListener = ignored -> {};

  private Shell(Context context, List<Page> pages) {
    this.context = context;
    pages.forEach(page -> this.pages.put(page.key(), page));
    this.collapsed = preferences.get(Preferences.SIDEBAR_COLLAPSED, false);
    this.theme = preferences.get(Preferences.THEME, DARK).equals(LIGHT) ? LIGHT : DARK;
    this.fontSize = preferences.get(Preferences.FONT_SIZE, DEFAULT_FONT_SIZE);

    // the navigation takes the whole height, and the header belongs to the page
    main.setTop(header());
    main.getStyleClass().add("shell");
    frame.setLeft(sidebar());
    frame.setCenter(main);
    frame.setBottom(footer());
    frame.getStyleClass().add("shell-frame");

    toasts.setAlignment(Pos.BOTTOM_RIGHT);
    toasts.setPickOnBounds(false);
    toasts.getStyleClass().add("toasts");
    StackPane.setAlignment(toasts, Pos.BOTTOM_RIGHT);

    buildLog();
    buildPalette();
    root.getChildren().setAll(frame, toasts, logDrawer, paletteLayer);
    root.getStyleClass().add("shell-root");

    applyTheme();
    applyFontSize();
    applyCollapsed();

    // the pages talk to the main window by those services
    Ui.navigator(this::open);
    Ui.notifier(
        new Ui.Notifier() {
          @Override
          public void info(String message) {
            log("info", message, null, false);
          }

          @Override
          public void success(String message) {
            log("success", message, null, true);
          }

          @Override
          public void error(String message, Throwable error) {
            log("error", message, error, true);
          }

          @Override
          public void record(String message, Throwable error) {
            log("error", message, error, false);
          }
        });
    Ui.badge((page, count) -> fx(() -> badge(page, count)));

    context.onConnectionChange(() -> fx(this::connectionChanged));
    connectionChanged();

    // restore the tabs and the page used last time
    this.pages
        .values()
        .forEach(
            page ->
                Hooks.tabs(page.node())
                    .ifPresent(
                        tabs -> {
                          preferences
                              .get("tab." + page.key())
                              .filter(tabs.names()::contains)
                              .ifPresent(tabs::select);
                          tabs.listen(
                              name -> {
                                preferences.set("tab." + page.key(), name);
                                updateTitle();
                              });
                        }));
    var last = preferences.get(Preferences.LAST_PAGE, "");
    select(this.pages.containsKey(last) ? last : pages.get(0).key(), true);

    // the number of running requests
    var timer =
        new Timeline(
            new KeyFrame(
                Duration.seconds(1),
                ignored -> {
                  var running = 0;
                  try {
                    running = context.cluster().isPresent() ? context.admin().runningRequests() : 0;
                  } catch (RuntimeException e) {
                    // the connection is closed
                  }
                  footerRequests.setText(
                      running == 0 ? "" : Format.plural(running, "request") + " running");
                }));
    timer.setCycleCount(Animation.INDEFINITE);
    root.sceneProperty()
        .addListener(
            (o, previous, scene) -> {
              if (scene == null) timer.stop();
              else timer.play();
            });
  }

  public Parent root() {
    return root;
  }

  /**
   * @param listener called with the title of window when the page or the connection is changed
   */
  public void onTitle(Consumer<String> listener) {
    this.titleListener = listener;
    updateTitle();
  }

  private static void fx(Runnable runnable) {
    if (Platform.isFxApplicationThread()) runnable.run();
    else Platform.runLater(runnable);
  }

  private static Button iconButton(Ikon icon, String tip, Runnable action) {
    var button = new Button();
    button.setGraphic(new FontIcon(icon));
    button.getStyleClass().addAll("flat", "button-icon", "header-button");
    button.setTooltip(new Tooltip(tip));
    button.setOnAction(ignored -> action.run());
    button.setFocusTraversable(false);
    return button;
  }

  private static Region spacer() {
    var spacer = new Region();
    HBox.setHgrow(spacer, Priority.ALWAYS);
    return spacer;
  }

  // ---------------------------------[layout]---------------------------------//

  private Node header() {
    title.getStyleClass().add("page-title");
    description.getStyleClass().add("page-description");
    var titles = new VBox(title, description);
    titles.setAlignment(Pos.CENTER_LEFT);
    // the long description is cut instead of squeezing the buttons
    titles.setMinWidth(0);
    title.setMinWidth(0);
    description.setMinWidth(0);

    var search = new Button("Search pages and actions");
    search.setGraphic(new FontIcon(Feather.SEARCH));
    search.getStyleClass().add("palette-trigger");
    search.setTooltip(new Tooltip("jump to any page or run an action (Ctrl+K)"));
    search.setOnAction(ignored -> togglePalette());
    search.setFocusTraversable(false);
    var searchHint = new Label("Ctrl K");
    searchHint.getStyleClass().add("kbd");
    search.setContentDisplay(ContentDisplay.LEFT);
    searchHint.setMinWidth(Region.USE_PREF_SIZE);
    var searchBox = new HBox(6, search, searchHint);
    searchBox.setAlignment(Pos.CENTER);
    searchBox.setMinWidth(Region.USE_PREF_SIZE);

    connection.getStyleClass().add("connection-chip");
    connection.setMinWidth(Region.USE_PREF_SIZE);
    connection.setFocusTraversable(false);
    connection.setOnAction(ignored -> open("connection", null, null));

    themeButton.getStyleClass().addAll("flat", "button-icon", "header-button");
    themeButton.setFocusTraversable(false);
    themeButton.setTooltip(
        new Tooltip("switch between the dark and the light theme (Ctrl+Shift+L)"));
    themeButton.setOnAction(ignored -> toggleTheme());

    var header =
        new HBox(
            12,
            iconButton(
                Feather.MENU, "collapse or expand the navigation (Ctrl+B)", this::toggleSidebar),
            titles,
            spacer(),
            searchBox,
            connection,
            iconButton(Feather.REFRESH_CW, "reload the current page (F5)", this::refresh),
            themeButton,
            iconButton(Feather.LIST, "show the history of messages (Ctrl+L)", this::toggleLog),
            iconButton(
                Feather.HELP_CIRCLE, "show the keyboard shortcuts (F1)", this::showShortcuts));
    header.setAlignment(Pos.CENTER_LEFT);
    header.getStyleClass().add("app-header");
    return header;
  }

  private Node sidebar() {
    var brand = new HBox(10);
    brand.setAlignment(Pos.CENTER_LEFT);
    brand.getStyleClass().add("sidebar-brand");
    var stream = Shell.class.getResourceAsStream("/logo.png");
    if (stream != null) {
      var logo = new ImageView(new Image(stream));
      logo.setFitHeight(26);
      logo.setPreserveRatio(true);
      logo.setSmooth(true);
      brand.getChildren().add(logo);
    }
    var name = new Label("Astraea");
    name.getStyleClass().add("sidebar-title");
    collapsible.add(name);
    brand.getChildren().add(name);
    sidebar.getChildren().add(brand);

    var group = new ToggleGroup();
    String previousGroup = null;
    var index = 0;
    for (var page : pages.values()) {
      if (!page.group().equals(previousGroup) && !page.group().isEmpty()) {
        var label = new Label(page.group().toUpperCase(Locale.ROOT));
        label.getStyleClass().add("sidebar-group");
        collapsible.add(label);
        sidebar.getChildren().add(label);
      }
      previousGroup = page.group();
      index += 1;
      var shortcut = index <= 9 ? " (Ctrl+" + index + ")" : "";
      var text = new Label(page.title());
      text.getStyleClass().add("sidebar-text");
      var badge = new Label();
      badge.getStyleClass().add("sidebar-badge");
      badge.setVisible(false);
      badge.setManaged(false);
      var icon = new FontIcon(page.icon());
      var graphic = new HBox(12, icon, text, spacer(), badge);
      graphic.setAlignment(Pos.CENTER_LEFT);
      collapsible.add(text);
      var item = new ToggleButton();
      item.setGraphic(graphic);
      item.setContentDisplay(ContentDisplay.GRAPHIC_ONLY);
      item.setToggleGroup(group);
      item.setMaxWidth(Double.MAX_VALUE);
      item.setAlignment(Pos.CENTER_LEFT);
      item.setTooltip(new Tooltip(page.title() + shortcut + "\n" + page.description()));
      item.getStyleClass().add("sidebar-item");
      item.setFocusTraversable(false);
      item.setOnAction(
          ignored -> {
            // clicking the selected item must not unselect it
            item.setSelected(true);
            select(page.key(), true);
          });
      items.put(page.key(), item);
      badges.put(page.key(), badge);
      sidebar.getChildren().add(item);
    }
    var filler = new Region();
    VBox.setVgrow(filler, Priority.ALWAYS);
    var version = new Label("v" + VersionUtils.VERSION);
    version.getStyleClass().add("sidebar-version");
    collapsible.add(version);
    sidebar.getChildren().addAll(filler, version);
    sidebar.getStyleClass().add("sidebar");
    return sidebar;
  }

  private Node footer() {
    footerConnection.getStyleClass().add("footer-connection");
    footerMessage.getStyleClass().add("footer-message");
    footerMessage.setMaxWidth(Double.MAX_VALUE);
    HBox.setHgrow(footerMessage, Priority.ALWAYS);
    footerMessage.setOnMouseClicked(ignored -> toggleLog());
    footerMessage.setTooltip(new Tooltip("click to show the history of messages"));
    var hint = new Label("F1 shortcuts  \u00b7  Ctrl+K search");
    hint.getStyleClass().add("footer-hint");
    var footer = new HBox(16, footerConnection, footerMessage, footerRequests, hint);
    footer.setAlignment(Pos.CENTER_LEFT);
    footer.getStyleClass().add("app-footer");
    return footer;
  }

  // ---------------------------------[navigation]---------------------------------//

  /** show the page. */
  private void select(String key, boolean record) {
    var page = pages.get(key);
    if (page == null) return;
    items.get(key).setSelected(true);
    if (key.equals(current)) return;
    current = key;
    main.setCenter(page.node());
    if (record) {
      // the pages after the current one are dropped, like the history of browser
      while (history.size() > historyIndex + 1) history.remove(history.size() - 1);
      history.add(key);
      historyIndex = history.size() - 1;
    }
    preferences.set(Preferences.LAST_PAGE, key);
    updateTitle();
    Hooks.shown(page.node());
  }

  private void open(String key, String tab, String query) {
    fx(
        () -> {
          var page = pages.get(key);
          if (page == null) return;
          // choose the tab before showing the page to avoid loading the previous tab
          if (tab != null) Hooks.tabs(page.node()).ifPresent(tabs -> tabs.select(tab));
          if (key.equals(current) && tab != null) Hooks.shown(page.node());
          select(key, true);
          if (query != null) Hooks.accept(Hooks.leaf(page.node()), Hooks.FILTER, query);
        });
  }

  private void go(int delta) {
    var next = historyIndex + delta;
    if (next < 0 || next >= history.size()) return;
    historyIndex = next;
    select(history.get(next), false);
  }

  private Optional<Page> currentPage() {
    return Optional.ofNullable(current).map(pages::get);
  }

  private Node leaf() {
    return currentPage().map(page -> Hooks.leaf(page.node())).orElse(null);
  }

  private void refresh() {
    Hooks.run(leaf(), Hooks.REFRESH);
  }

  /** run the form of page. */
  public void submit(String key) {
    var page = pages.get(key);
    if (page != null) Hooks.run(Hooks.leaf(page.node()), Hooks.SUBMIT);
  }

  private void nextTab(int delta) {
    currentPage()
        .flatMap(page -> Hooks.tabs(page.node()))
        .ifPresent(
            tabs -> {
              var names = tabs.names();
              if (names.size() < 2) return;
              var index = names.indexOf(tabs.selected()) + delta;
              tabs.select(names.get(((index % names.size()) + names.size()) % names.size()));
            });
  }

  private void updateTitle() {
    var page = currentPage();
    if (page.isEmpty()) return;
    var tab =
        Hooks.tabs(page.get().node())
            .filter(tabs -> tabs.names().size() > 1)
            .map(tabs -> "  /  " + tabs.selected())
            .orElse("");
    title.setText(page.get().title() + tab);
    description.setText(page.get().description());
    titleListener.accept(
        "Astraea"
            + context.cluster().map(cluster -> " - " + cluster).orElse("")
            + " - "
            + page.get().title());
  }

  private void badge(String key, int count) {
    var badge = badges.get(key);
    if (badge == null) return;
    badge.setText(count > 99 ? "99+" : String.valueOf(count));
    badge.setVisible(count > 0);
    badge.setManaged(count > 0 && !collapsed);
  }

  private void connectionChanged() {
    var cluster = context.cluster();
    connection.getStyleClass().removeAll("connected", "disconnected");
    connection.getStyleClass().add(cluster.isPresent() ? "connected" : "disconnected");
    var dot = new Label("\u25cf");
    dot.getStyleClass().add("connection-dot");
    connection.setGraphic(dot);
    connection.setText(
        cluster
            .map(
                c ->
                    (c.length() > 28 ? c.substring(0, 28) + "..." : c)
                        + "  \u00b7  "
                        + Format.plural(context.brokers(), "broker"))
            .orElse("Not connected"));
    connection.setTooltip(
        new Tooltip(
            cluster
                .map(c -> "connected to " + c + "\nclick to change the connection")
                .orElse("click to connect to a cluster")));
    footerConnection.setText(cluster.map(c -> "connected to " + c).orElse("not connected"));
    if (cluster.isEmpty()) badges.keySet().forEach(key -> badge(key, 0));
    updateTitle();
  }

  // ---------------------------------[appearance]---------------------------------//

  private void applyTheme() {
    Application.setUserAgentStylesheet(
        theme.equals(LIGHT)
            ? new PrimerLight().getUserAgentStylesheet()
            : new PrimerDark().getUserAgentStylesheet());
    root.getStyleClass().removeAll("theme-dark", "theme-light");
    root.getStyleClass().add("theme-" + theme);
    themeButton.setGraphic(new FontIcon(theme.equals(LIGHT) ? Feather.MOON : Feather.SUN));
  }

  private void toggleTheme() {
    theme = theme.equals(LIGHT) ? DARK : LIGHT;
    preferences.set(Preferences.THEME, theme);
    applyTheme();
  }

  private void applyFontSize() {
    root.setStyle("-fx-font-size: " + fontSize + "px;");
  }

  private void zoom(double delta) {
    fontSize = delta == 0 ? DEFAULT_FONT_SIZE : Math.max(10, Math.min(22, fontSize + delta));
    preferences.set(Preferences.FONT_SIZE, fontSize);
    applyFontSize();
  }

  private void applyCollapsed() {
    sidebar.getStyleClass().remove("collapsed");
    if (collapsed) sidebar.getStyleClass().add("collapsed");
    collapsible.forEach(
        node -> {
          node.setVisible(!collapsed);
          node.setManaged(!collapsed);
        });
    badges.values().forEach(badge -> badge.setManaged(badge.isVisible() && !collapsed));
  }

  private void toggleSidebar() {
    collapsed = !collapsed;
    preferences.set(Preferences.SIDEBAR_COLLAPSED, collapsed);
    applyCollapsed();
  }

  // ---------------------------------[messages]---------------------------------//

  private void log(String level, String message, Throwable error, boolean toast) {
    if (message == null || message.isBlank()) return;
    var page = currentPage().map(Page::title).orElse("");
    var entry =
        new Entry(
            LocalTime.now().truncatedTo(ChronoUnit.SECONDS),
            level,
            page,
            message,
            error == null ? "" : Format.stackTrace(error));
    fx(
        () -> {
          entries.add(0, entry);
          if (entries.size() > 500) entries.remove(entries.size() - 1);
          footerMessage.setText("[" + entry.time() + "] " + message.replace('\n', ' '));
          footerMessage.getStyleClass().removeAll("footer-error", "footer-success");
          if (level.equals("error")) footerMessage.getStyleClass().add("footer-error");
          if (level.equals("success")) footerMessage.getStyleClass().add("footer-success");
          if (toast) toast(level, message);
        });
  }

  private void toast(String level, String message) {
    var icon =
        new FontIcon(
            level.equals("error")
                ? Feather.ALERT_TRIANGLE
                : level.equals("success") ? Feather.CHECK_CIRCLE : Feather.INFO);
    var label = new Label(message.length() > 300 ? message.substring(0, 300) + " ..." : message);
    label.setWrapText(true);
    label.setMaxWidth(380);
    var close = new Button();
    close.setGraphic(new FontIcon(Feather.X));
    close.getStyleClass().addAll("flat", "button-icon", "small");
    close.setFocusTraversable(false);
    var box = new HBox(10, icon, label, close);
    box.setAlignment(Pos.TOP_LEFT);
    box.getStyleClass().addAll("toast", "toast-" + level);
    box.setMaxWidth(Region.USE_PREF_SIZE);
    close.setOnAction(ignored -> toasts.getChildren().remove(box));
    // the detail of error is in the history
    if (level.equals("error"))
      label.setOnMouseClicked(
          ignored -> {
            toasts.getChildren().remove(box);
            if (!logDrawer.isVisible()) toggleLog();
          });
    toasts.getChildren().add(box);
    while (toasts.getChildren().size() > 4) toasts.getChildren().remove(0);
    var pause = new PauseTransition(Duration.seconds(level.equals("error") ? 10 : 4));
    pause.setOnFinished(ignored -> toasts.getChildren().remove(box));
    pause.play();
  }

  private void buildLog() {
    var heading = new Label("Activity");
    heading.getStyleClass().add("drawer-title");
    var list = new ListView<>(entries);
    list.getStyleClass().add("log-list");
    list.setPlaceholder(new Label("no messages yet"));
    list.setCellFactory(
        ignored ->
            new ListCell<>() {
              @Override
              protected void updateItem(Entry entry, boolean empty) {
                super.updateItem(entry, empty);
                getStyleClass().removeAll("log-error", "log-success");
                if (empty || entry == null) {
                  setText(null);
                  return;
                }
                setText(
                    "["
                        + entry.time()
                        + "] "
                        + (entry.page().isEmpty() ? "" : entry.page() + ": ")
                        + entry.message());
                setWrapText(true);
                setPrefWidth(0);
                if (entry.level().equals("error")) getStyleClass().add("log-error");
                if (entry.level().equals("success")) getStyleClass().add("log-success");
              }
            });
    var details = new TextArea();
    details.setEditable(false);
    details.setPromptText("select a message to see its details");
    details.getStyleClass().add("mono");
    details.setPrefRowCount(10);
    list.getSelectionModel()
        .selectedItemProperty()
        .addListener(
            (o, previous, entry) ->
                details.setText(
                    entry == null
                        ? ""
                        : entry.message()
                            + (entry.details().isEmpty() ? "" : "\n\n" + entry.details())));
    var copy = new Button("copy all");
    copy.getStyleClass().addAll("flat", "small");
    copy.setOnAction(
        ignored -> {
          var builder = new StringBuilder();
          entries.forEach(
              entry ->
                  builder
                      .append("[")
                      .append(entry.time())
                      .append("] ")
                      .append(entry.level())
                      .append(" ")
                      .append(entry.page())
                      .append(": ")
                      .append(entry.message())
                      .append(entry.details().isEmpty() ? "" : "\n" + entry.details())
                      .append("\n"));
          var content = new ClipboardContent();
          content.putString(builder.toString());
          Clipboard.getSystemClipboard().setContent(content);
        });
    var clear = new Button("clear");
    clear.getStyleClass().addAll("flat", "small");
    clear.setOnAction(ignored -> entries.clear());
    var close = iconButton(Feather.X, "close (Esc)", this::toggleLog);
    var head = new HBox(8, heading, spacer(), copy, clear, close);
    head.setAlignment(Pos.CENTER_LEFT);
    VBox.setVgrow(list, Priority.ALWAYS);
    logDrawer.getChildren().setAll(head, list, details);
    logDrawer.getStyleClass().addAll("drawer", "log-drawer");
    logDrawer.setMaxWidth(520);
    logDrawer.setVisible(false);
    logDrawer.setManaged(false);
    StackPane.setAlignment(logDrawer, Pos.CENTER_RIGHT);
  }

  private void toggleLog() {
    var visible = !logDrawer.isVisible();
    logDrawer.setVisible(visible);
    logDrawer.setManaged(visible);
  }

  // ---------------------------------[command palette]---------------------------------//

  private List<Command> commands() {
    var commands = new ArrayList<Command>();
    var index = 0;
    for (var page : pages.values()) {
      index += 1;
      var key = page.key();
      commands.add(
          new Command(
              "Go to " + page.title(),
              index <= 9 ? "Ctrl+" + index : "",
              () -> open(key, null, null)));
      Hooks.tabs(page.node())
          .filter(tabs -> tabs.names().size() > 1)
          .ifPresent(
              tabs ->
                  tabs.names()
                      .forEach(
                          tab ->
                              commands.add(
                                  new Command(
                                      page.title() + "  /  " + tab,
                                      "",
                                      () -> open(key, tab, null)))));
    }
    commands.add(new Command("Reload the current page", "F5", this::refresh));
    commands.add(
        new Command(
            "Focus the filter of table", "Ctrl+F", () -> Hooks.run(leaf(), Hooks.FOCUS_FILTER)));
    commands.add(
        new Command("Export the table as CSV", "Ctrl+E", () -> Hooks.run(leaf(), Hooks.EXPORT)));
    commands.add(new Command("Switch the dark / light theme", "Ctrl+Shift+L", this::toggleTheme));
    commands.add(new Command("Collapse / expand the navigation", "Ctrl+B", this::toggleSidebar));
    commands.add(new Command("Show the history of messages", "Ctrl+L", this::toggleLog));
    commands.add(new Command("Show the keyboard shortcuts", "F1", this::showShortcuts));
    commands.add(new Command("Zoom in", "Ctrl +", () -> zoom(1)));
    commands.add(new Command("Zoom out", "Ctrl -", () -> zoom(-1)));
    commands.add(new Command("Reset the zoom", "Ctrl+0", () -> zoom(0)));
    commands.add(new Command("Go back", "Alt+Left", () -> go(-1)));
    commands.add(new Command("Go forward", "Alt+Right", () -> go(1)));
    if (context.cluster().isPresent())
      commands.add(
          new Command(
              "Disconnect from the cluster",
              "",
              () -> {
                context.disconnect();
                open("connection", null, null);
              }));
    return commands;
  }

  private void buildPalette() {
    paletteField.setPromptText("type to search pages and actions");
    paletteField.getStyleClass().add("palette-field");
    paletteList.getStyleClass().add("palette-list");
    paletteList.setPlaceholder(new Label("nothing matches"));
    paletteList.setFocusTraversable(false);
    paletteList.setCellFactory(
        ignored ->
            new ListCell<>() {
              @Override
              protected void updateItem(Command command, boolean empty) {
                super.updateItem(command, empty);
                if (empty || command == null) {
                  setGraphic(null);
                  setText(null);
                  return;
                }
                var name = new Label(command.title());
                var hint = new Label(command.hint());
                hint.getStyleClass().add("kbd");
                hint.setVisible(!command.hint().isEmpty());
                var row = new HBox(8, name, spacer(), hint);
                row.setAlignment(Pos.CENTER_LEFT);
                setGraphic(row);
                setText(null);
              }
            });
    paletteList.setOnMouseClicked(ignored -> runPalette());
    paletteField.textProperty().addListener((o, previous, now) -> filterPalette());
    paletteField.addEventFilter(
        KeyEvent.KEY_PRESSED,
        event -> {
          var model = paletteList.getSelectionModel();
          switch (event.getCode()) {
            case DOWN -> {
              model.select(
                  Math.min(paletteList.getItems().size() - 1, model.getSelectedIndex() + 1));
              paletteList.scrollTo(model.getSelectedIndex());
              event.consume();
            }
            case UP -> {
              model.select(Math.max(0, model.getSelectedIndex() - 1));
              paletteList.scrollTo(model.getSelectedIndex());
              event.consume();
            }
            case ENTER -> {
              runPalette();
              event.consume();
            }
            case ESCAPE -> {
              togglePalette();
              event.consume();
            }
            default -> {}
          }
        });
    var box = new VBox(8, paletteField, paletteList);
    box.getStyleClass().add("palette");
    box.setMaxWidth(560);
    box.setMaxHeight(440);
    StackPane.setAlignment(box, Pos.TOP_CENTER);
    paletteLayer.getChildren().setAll(box);
    paletteLayer.getStyleClass().add("palette-layer");
    // clicking outside the palette closes it
    paletteLayer.setOnMouseClicked(
        event -> {
          if (event.getTarget() == paletteLayer) togglePalette();
        });
    paletteLayer.setVisible(false);
    paletteLayer.setManaged(false);
  }

  private void filterPalette() {
    var words =
        (paletteField.getText() == null ? "" : paletteField.getText())
            .toLowerCase(Locale.ROOT)
            .trim()
            .split("\\s+");
    paletteList
        .getItems()
        .setAll(
            commands().stream()
                .filter(
                    command -> {
                      var text = command.title().toLowerCase(Locale.ROOT);
                      for (var word : words) if (!text.contains(word)) return false;
                      return true;
                    })
                .toList());
    paletteList.getSelectionModel().selectFirst();
  }

  private void togglePalette() {
    var visible = !paletteLayer.isVisible();
    paletteLayer.setVisible(visible);
    paletteLayer.setManaged(visible);
    if (visible) {
      paletteField.clear();
      filterPalette();
      paletteField.requestFocus();
    }
  }

  private void runPalette() {
    var command = paletteList.getSelectionModel().getSelectedItem();
    if (command == null) return;
    togglePalette();
    command.action().run();
  }

  // ---------------------------------[keyboard]---------------------------------//

  private static KeyCombination shortcut(KeyCode code, KeyCombination.Modifier... modifiers) {
    var all = new ArrayList<KeyCombination.Modifier>(List.of(modifiers));
    all.add(KeyCombination.SHORTCUT_DOWN);
    return new KeyCodeCombination(code, all.toArray(KeyCombination.Modifier[]::new));
  }

  private static final List<KeyCode> DIGITS =
      List.of(
          KeyCode.DIGIT1,
          KeyCode.DIGIT2,
          KeyCode.DIGIT3,
          KeyCode.DIGIT4,
          KeyCode.DIGIT5,
          KeyCode.DIGIT6,
          KeyCode.DIGIT7,
          KeyCode.DIGIT8,
          KeyCode.DIGIT9);

  private static final Map<String, String> SHORTCUTS = shortcuts();

  private static Map<String, String> shortcuts() {
    var shortcuts = new LinkedHashMap<String, String>();
    shortcuts.put("Ctrl+K", "search pages and actions");
    shortcuts.put("Ctrl+1 ... Ctrl+9", "open the page by its order");
    shortcuts.put("Ctrl+Tab / Ctrl+Shift+Tab", "next / previous tab of page");
    shortcuts.put("Alt+Left / Alt+Right", "go back / forward");
    shortcuts.put("F5 or Ctrl+R", "reload the current page");
    shortcuts.put("Ctrl+F", "focus the filter of table");
    shortcuts.put("Esc", "clear the filter, close the panel, or clear the selection");
    shortcuts.put("Up / Down (in filter)", "reuse the previous filters");
    shortcuts.put("Ctrl+E", "export the table as CSV");
    shortcuts.put("Ctrl+A", "select all rows of table");
    shortcuts.put("Ctrl+C", "copy the clicked cell (or the selected rows)");
    shortcuts.put("Ctrl+Shift+C", "copy all rows as CSV");
    shortcuts.put("Space", "show the details of selected row");
    shortcuts.put("Enter", "alter the selected rows (or show the details)");
    shortcuts.put("Ctrl+B", "collapse / expand the navigation");
    shortcuts.put("Ctrl+L", "show the history of messages");
    shortcuts.put("Ctrl+Shift+L", "switch the dark / light theme");
    shortcuts.put("Ctrl + / Ctrl - / Ctrl+0", "zoom in / zoom out / reset");
    shortcuts.put("F1", "show this list");
    return shortcuts;
  }

  /** register the shortcuts to the window. */
  public void install(Scene scene) {
    var palette = shortcut(KeyCode.K);
    var reload = shortcut(KeyCode.R);
    var filter = shortcut(KeyCode.F);
    var export = shortcut(KeyCode.E);
    var side = shortcut(KeyCode.B);
    var log = shortcut(KeyCode.L);
    var themeKey = shortcut(KeyCode.L, KeyCombination.SHIFT_DOWN);
    var zoomIn =
        List.of(
            new KeyCodeCombination(
                KeyCode.EQUALS, KeyCombination.SHORTCUT_DOWN, KeyCombination.SHIFT_ANY),
            new KeyCodeCombination(
                KeyCode.PLUS, KeyCombination.SHORTCUT_DOWN, KeyCombination.SHIFT_ANY),
            shortcut(KeyCode.ADD));
    var zoomOut = List.of(shortcut(KeyCode.MINUS), shortcut(KeyCode.SUBTRACT));
    var zoomReset = List.of(shortcut(KeyCode.DIGIT0), shortcut(KeyCode.NUMPAD0));
    var nextTab = new KeyCodeCombination(KeyCode.TAB, KeyCombination.CONTROL_DOWN);
    var previousTab =
        new KeyCodeCombination(KeyCode.TAB, KeyCombination.CONTROL_DOWN, KeyCombination.SHIFT_DOWN);
    var back = new KeyCodeCombination(KeyCode.LEFT, KeyCombination.ALT_DOWN);
    var forward = new KeyCodeCombination(KeyCode.RIGHT, KeyCombination.ALT_DOWN);
    scene.addEventFilter(
        KeyEvent.KEY_PRESSED,
        event -> {
          var handled = true;
          if (palette.match(event)) togglePalette();
          else if (event.getCode() == KeyCode.ESCAPE && paletteLayer.isVisible()) togglePalette();
          else if (event.getCode() == KeyCode.ESCAPE && logDrawer.isVisible()) toggleLog();
          else if (paletteLayer.isVisible()) handled = false;
          else if (event.getCode() == KeyCode.F5 || reload.match(event)) refresh();
          else if (event.getCode() == KeyCode.F1) showShortcuts();
          else if (filter.match(event)) Hooks.run(leaf(), Hooks.FOCUS_FILTER);
          else if (export.match(event)) Hooks.run(leaf(), Hooks.EXPORT);
          else if (side.match(event)) toggleSidebar();
          else if (themeKey.match(event)) toggleTheme();
          else if (log.match(event)) toggleLog();
          else if (zoomIn.stream().anyMatch(c -> c.match(event))) zoom(1);
          else if (zoomOut.stream().anyMatch(c -> c.match(event))) zoom(-1);
          else if (zoomReset.stream().anyMatch(c -> c.match(event))) zoom(0);
          else if (previousTab.match(event)) nextTab(-1);
          else if (nextTab.match(event)) nextTab(1);
          else if (back.match(event) && !typing(scene)) go(-1);
          else if (forward.match(event) && !typing(scene)) go(1);
          else {
            handled = false;
            for (var index = 0; index < DIGITS.size(); index++) {
              if (shortcut(DIGITS.get(index)).match(event) && index < pages.size()) {
                open(List.copyOf(pages.keySet()).get(index), null, null);
                handled = true;
                break;
              }
            }
          }
          if (handled) event.consume();
        });
  }

  /**
   * @return true if users are typing text, so the keys used to move the cursor must not be taken
   */
  private static boolean typing(Scene scene) {
    return scene.getFocusOwner() instanceof TextInputControl;
  }

  private void showShortcuts() {
    var grid = new GridPane();
    grid.setHgap(24);
    grid.setVgap(8);
    var row = 0;
    for (var entry : SHORTCUTS.entrySet()) {
      var key = new Label(entry.getKey());
      key.getStyleClass().add("kbd");
      grid.add(key, 0, row);
      grid.add(new Label(entry.getValue()), 1, row);
      row += 1;
    }
    var note = new Label("Ctrl is Command on macOS");
    note.getStyleClass().add("text-muted");
    var dialog = new Dialog<ButtonType>();
    Dialogs.style(dialog, root);
    dialog.setTitle("Keyboard shortcuts");
    dialog.setHeaderText("Keyboard shortcuts");
    dialog.getDialogPane().setContent(new VBox(16, grid, note));
    dialog.getDialogPane().getButtonTypes().setAll(ButtonType.CLOSE);
    dialog.showAndWait();
  }
}
