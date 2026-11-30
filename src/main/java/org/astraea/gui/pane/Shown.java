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

import javafx.scene.Node;

/**
 * The pages are created at startup, so they need a way to know when they get displayed. A page
 * registers the action, and the navigation (see {@link Sidebar} and {@link Slide}) fires it.
 */
final class Shown {

  private static final String KEY = "astraea.shown";

  static void register(Node node, Runnable action) {
    node.getProperties().put(KEY, action);
  }

  static void fire(Node node) {
    if (node.getProperties().get(KEY) instanceof Runnable action) action.run();
  }

  private Shown() {}
}
