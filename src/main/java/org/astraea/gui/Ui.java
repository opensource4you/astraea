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

import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * The services offered by the main window. The pages use them to talk to the main window without
 * knowing it. All of them do nothing before the main window gets created, so the pages can be
 * tested alone.
 */
public final class Ui {

  public interface Navigator {
    /**
     * @param page the key of page
     * @param tab the name of tab. null means the current tab
     * @param query the text of filter. null means the filter is unchanged
     */
    void open(String page, String tab, String query);
  }

  public interface Notifier {
    void info(String message);

    void success(String message);

    /**
     * @param message shown to users
     * @param error the detail of error. It could be null
     */
    void error(String message, Throwable error);

    /**
     * keep the error in the history without interrupting users. It is used by the errors which are
     * already shown by the page.
     */
    void record(String message, Throwable error);
  }

  private static final Notifier SILENT =
      new Notifier() {
        @Override
        public void info(String message) {}

        @Override
        public void success(String message) {}

        @Override
        public void error(String message, Throwable error) {}

        @Override
        public void record(String message, Throwable error) {}
      };

  private static volatile Navigator navigator = (page, tab, query) -> {};
  private static volatile Notifier notifier = SILENT;
  private static volatile Preferences preferences = Preferences.memory();
  private static volatile Consumer<String> browser = url -> {};
  private static volatile BiConsumer<String, Integer> badge = (page, count) -> {};
  private static volatile String stylesheet = null;

  public static Navigator navigator() {
    return navigator;
  }

  public static void navigator(Navigator navigator) {
    Ui.navigator = navigator;
  }

  /** open the page and keep the current tab and filter. */
  public static void open(String page) {
    navigator.open(page, null, null);
  }

  public static Notifier notifier() {
    return notifier;
  }

  public static void notifier(Notifier notifier) {
    Ui.notifier = notifier;
  }

  public static Preferences preferences() {
    return preferences;
  }

  public static void preferences(Preferences preferences) {
    Ui.preferences = preferences;
  }

  /** open the url by the browser of system */
  public static void browse(String url) {
    browser.accept(url);
  }

  public static void browser(Consumer<String> browser) {
    Ui.browser = browser;
  }

  /**
   * show the number beside the page on the navigation
   *
   * @param page the key of page
   * @param count zero hides the number
   */
  public static void badge(String page, int count) {
    badge.accept(page, count);
  }

  public static void badge(BiConsumer<String, Integer> badge) {
    Ui.badge = badge;
  }

  /**
   * @return the url of stylesheet used by all windows. It could be null
   */
  public static String stylesheet() {
    return stylesheet;
  }

  public static void stylesheet(String stylesheet) {
    Ui.stylesheet = stylesheet;
  }

  private Ui() {}
}
