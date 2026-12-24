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
package org.astraea.gui;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Properties;

/**
 * The settings of GUI. They are saved to the home folder of user, so they survive the reboot (the
 * temporary folder used previously gets cleaned by system). All failures of file are swallowed,
 * since the GUI must work without the settings.
 */
public final class Preferences {

  /** the description of a cluster used by users */
  public record Connection(
      String bootstrapServers,
      Optional<Integer> brokerJmxPort,
      Optional<String> workerUrl,
      Optional<Integer> workerJmxPort) {}

  public static final String THEME = "theme";
  public static final String FONT_SIZE = "font.size";
  public static final String SIDEBAR_COLLAPSED = "sidebar.collapsed";
  public static final String LAST_PAGE = "page.last";
  public static final String AUTO_CONNECT = "connection.auto";
  public static final String WINDOW_X = "window.x";
  public static final String WINDOW_Y = "window.y";
  public static final String WINDOW_WIDTH = "window.width";
  public static final String WINDOW_HEIGHT = "window.height";
  public static final String WINDOW_MAXIMIZED = "window.maximized";

  static final int MAX_CONNECTIONS = 8;

  private static final String CONNECTION_PREFIX = "connection.";

  /**
   * @return the folder to save the files of GUI. It can be changed by the system property
   *     "astraea.home"
   */
  public static Path home() {
    var custom = System.getProperty("astraea.home");
    if (custom != null && !custom.isBlank()) return Path.of(custom);
    return Path.of(System.getProperty("user.home", "."), ".astraea");
  }

  public static Preferences load() {
    return of(home().resolve("gui.properties"));
  }

  public static Preferences of(Path file) {
    var preferences = new Preferences(file);
    if (Files.isRegularFile(file)) {
      try (var input = Files.newInputStream(file)) {
        preferences.properties.load(input);
      } catch (IOException | IllegalArgumentException ignored) {
        // the broken file is replaced by next save
      }
    }
    return preferences;
  }

  /**
   * @return the preferences which are not saved to file
   */
  public static Preferences memory() {
    return new Preferences(null);
  }

  private final Path file;

  private final Properties properties = new Properties();

  private Preferences(Path file) {
    this.file = file;
  }

  public synchronized Optional<String> get(String key) {
    return Optional.ofNullable(properties.getProperty(key)).filter(value -> !value.isBlank());
  }

  public String get(String key, String defaultValue) {
    return get(key).orElse(defaultValue);
  }

  public double get(String key, double defaultValue) {
    try {
      return get(key).map(Double::parseDouble).orElse(defaultValue);
    } catch (NumberFormatException e) {
      return defaultValue;
    }
  }

  public boolean get(String key, boolean defaultValue) {
    return get(key).map(Boolean::parseBoolean).orElse(defaultValue);
  }

  /**
   * @param value to save. The null value removes the key
   */
  public synchronized void set(String key, Object value) {
    if (value == null) properties.remove(key);
    else properties.setProperty(key, value.toString());
    save();
  }

  /**
   * @return the connections used by users. The first one is the latest one.
   */
  public synchronized List<Connection> connections() {
    var result = new ArrayList<Connection>();
    for (var index = 0; index < MAX_CONNECTIONS; index++) {
      var prefix = CONNECTION_PREFIX + index + ".";
      var bootstrap = get(prefix + "bootstrap");
      if (bootstrap.isEmpty()) continue;
      result.add(
          new Connection(
              bootstrap.get(),
              integer(prefix + "brokerJmxPort"),
              get(prefix + "workerUrl"),
              integer(prefix + "workerJmxPort")));
    }
    return List.copyOf(result);
  }

  private Optional<Integer> integer(String key) {
    try {
      return get(key).map(Integer::parseInt);
    } catch (NumberFormatException e) {
      return Optional.empty();
    }
  }

  /** put the connection to the head of list. The existent one having same servers is replaced. */
  public synchronized void remember(Connection connection) {
    var all = new ArrayList<Connection>();
    all.add(connection);
    connections().stream()
        .filter(c -> !c.bootstrapServers().equals(connection.bootstrapServers()))
        .forEach(all::add);
    write(all);
  }

  public synchronized void forget(String bootstrapServers) {
    write(
        connections().stream()
            .filter(c -> !c.bootstrapServers().equals(bootstrapServers))
            .toList());
  }

  private void write(List<Connection> connections) {
    properties.stringPropertyNames().stream()
        .filter(name -> name.startsWith(CONNECTION_PREFIX) && !name.equals(AUTO_CONNECT))
        .toList()
        .forEach(properties::remove);
    for (var index = 0; index < Math.min(MAX_CONNECTIONS, connections.size()); index++) {
      var prefix = CONNECTION_PREFIX + index + ".";
      var connection = connections.get(index);
      properties.setProperty(prefix + "bootstrap", connection.bootstrapServers());
      connection
          .brokerJmxPort()
          .ifPresent(port -> properties.setProperty(prefix + "brokerJmxPort", port.toString()));
      connection.workerUrl().ifPresent(url -> properties.setProperty(prefix + "workerUrl", url));
      connection
          .workerJmxPort()
          .ifPresent(port -> properties.setProperty(prefix + "workerJmxPort", port.toString()));
    }
    save();
  }

  private void save() {
    if (file == null) return;
    try {
      if (file.getParent() != null) Files.createDirectories(file.getParent());
      try (var output = Files.newOutputStream(file)) {
        properties.store(output, "The settings of Astraea GUI");
      }
    } catch (IOException ignored) {
      // the GUI must work even if the file is not writable
    }
  }
}
