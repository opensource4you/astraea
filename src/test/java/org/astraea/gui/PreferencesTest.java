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

import java.nio.file.Files;
import java.util.Optional;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class PreferencesTest {

  @Test
  void testValues() throws Exception {
    var file = Files.createTempDirectory("astraea").resolve("sub").resolve("gui.properties");
    var preferences = Preferences.of(file);
    Assertions.assertEquals("dark", preferences.get(Preferences.THEME, "dark"));
    Assertions.assertEquals(14D, preferences.get(Preferences.FONT_SIZE, 14D));
    Assertions.assertFalse(preferences.get(Preferences.AUTO_CONNECT, false));

    preferences.set(Preferences.THEME, "light");
    preferences.set(Preferences.FONT_SIZE, 16D);
    preferences.set(Preferences.AUTO_CONNECT, true);
    Assertions.assertTrue(Files.isRegularFile(file));

    // the values are saved to the file
    var reloaded = Preferences.of(file);
    Assertions.assertEquals("light", reloaded.get(Preferences.THEME, "dark"));
    Assertions.assertEquals(16D, reloaded.get(Preferences.FONT_SIZE, 14D));
    Assertions.assertTrue(reloaded.get(Preferences.AUTO_CONNECT, false));

    reloaded.set(Preferences.THEME, null);
    Assertions.assertEquals("dark", Preferences.of(file).get(Preferences.THEME, "dark"));

    // the invalid value is replaced by the default
    reloaded.set(Preferences.FONT_SIZE, "abc");
    Assertions.assertEquals(14D, reloaded.get(Preferences.FONT_SIZE, 14D));
  }

  @Test
  void testConnections() throws Exception {
    var file = Files.createTempDirectory("astraea").resolve("gui.properties");
    var preferences = Preferences.of(file);
    Assertions.assertEquals(0, preferences.connections().size());
    preferences.set(Preferences.AUTO_CONNECT, true);

    var first =
        new Preferences.Connection(
            "host:9092", Optional.of(1099), Optional.of("worker:8083"), Optional.empty());
    preferences.remember(first);
    Assertions.assertEquals(first, Preferences.of(file).connections().get(0));

    var second =
        new Preferences.Connection(
            "another:9092", Optional.empty(), Optional.empty(), Optional.of(2000));
    preferences.remember(second);
    Assertions.assertEquals(2, preferences.connections().size());
    Assertions.assertEquals(second, preferences.connections().get(0));
    Assertions.assertEquals(first, preferences.connections().get(1));

    // the existent connection is moved to the head, and its fields are replaced
    var updated =
        new Preferences.Connection(
            "host:9092", Optional.empty(), Optional.empty(), Optional.empty());
    preferences.remember(updated);
    Assertions.assertEquals(2, preferences.connections().size());
    Assertions.assertEquals(updated, Preferences.of(file).connections().get(0));

    preferences.forget("another:9092");
    Assertions.assertEquals(1, Preferences.of(file).connections().size());

    // only the latest connections are kept
    IntStream.range(0, Preferences.MAX_CONNECTIONS + 3)
        .forEach(
            index ->
                preferences.remember(
                    new Preferences.Connection(
                        "host" + index + ":9092",
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty())));
    var connections = Preferences.of(file).connections();
    Assertions.assertEquals(Preferences.MAX_CONNECTIONS, connections.size());
    Assertions.assertEquals(
        "host" + (Preferences.MAX_CONNECTIONS + 2) + ":9092",
        connections.get(0).bootstrapServers());
    // the other settings are not removed by connections
    Assertions.assertTrue(Preferences.of(file).get(Preferences.AUTO_CONNECT, false));
  }

  @Test
  void testMemory() {
    var preferences = Preferences.memory();
    preferences.set(Preferences.THEME, "light");
    Assertions.assertEquals("light", preferences.get(Preferences.THEME, "dark"));
  }
}
