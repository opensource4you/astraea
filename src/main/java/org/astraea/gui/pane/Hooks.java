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
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javafx.scene.Node;

/**
 * The pages are created at startup, and they are plain nodes. The main window needs to ask them to
 * do something (reload, focus the filter, and so on), so the pages register the actions to the
 * properties of nodes, and the main window fires them.
 */
public final class Hooks {

  /** Runnable. the page gets displayed */
  public static final String SHOWN = "astraea.shown";

  /** Runnable. reload the data */
  public static final String REFRESH = "astraea.refresh";

  /** Runnable. run the action of form */
  public static final String SUBMIT = "astraea.submit";

  /** Consumer of String. change the text of filter */
  public static final String FILTER = "astraea.filter";

  /** Runnable. move the focus to the filter */
  public static final String FOCUS_FILTER = "astraea.focusFilter";

  /** Runnable. save the table to a file */
  public static final String EXPORT = "astraea.export";

  /** Supplier of Node. the child displayed by this node */
  public static final String ACTIVE = "astraea.active";

  /** {@link Tabs}. the tabs of this node */
  public static final String TABS = "astraea.tabs";

  public interface Tabs {
    List<String> names();

    String selected();

    void select(String name);

    /**
     * @param listener called with the name of tab when users choose another tab
     */
    void listen(Consumer<String> listener);
  }

  public static void register(Node node, String key, Object action) {
    node.getProperties().put(key, action);
  }

  /**
   * @return true if the node has the action
   */
  public static boolean run(Node node, String key) {
    if (node != null && node.getProperties().get(key) instanceof Runnable action) {
      action.run();
      return true;
    }
    return false;
  }

  @SuppressWarnings("unchecked")
  public static boolean accept(Node node, String key, String value) {
    if (node != null && node.getProperties().get(key) instanceof Consumer<?> action) {
      ((Consumer<String>) action).accept(value);
      return true;
    }
    return false;
  }

  public static Optional<Tabs> tabs(Node node) {
    if (node != null && node.getProperties().get(TABS) instanceof Tabs tabs)
      return Optional.of(tabs);
    return Optional.empty();
  }

  /**
   * @return the innermost node displayed now. A page may have tabs, and the tab is the one doing
   *     the work.
   */
  public static Node leaf(Node node) {
    var current = node;
    for (var depth = 0; depth < 8 && current != null; depth++) {
      if (current.getProperties().get(ACTIVE) instanceof Supplier<?> supplier
          && supplier.get() instanceof Node next
          && next != current) current = next;
      else break;
    }
    return current;
  }

  public static void shown(Node node) {
    run(node, SHOWN);
  }

  private Hooks() {}
}
