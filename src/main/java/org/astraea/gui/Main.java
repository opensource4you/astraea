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

import java.util.List;
import java.util.Optional;
import javafx.application.Application;
import javafx.geometry.Rectangle2D;
import javafx.scene.Scene;
import javafx.scene.image.Image;
import javafx.stage.Screen;
import javafx.stage.Stage;
import org.astraea.gui.pane.Dialogs;
import org.astraea.gui.pane.Shell;
import org.astraea.gui.tab.AboutNode;
import org.astraea.gui.tab.BrokerNode;
import org.astraea.gui.tab.ClientNode;
import org.astraea.gui.tab.ClusterNode;
import org.astraea.gui.tab.ConnectorNode;
import org.astraea.gui.tab.DataNode;
import org.astraea.gui.tab.FeatureNode;
import org.astraea.gui.tab.OverviewNode;
import org.astraea.gui.tab.QuorumNode;
import org.astraea.gui.tab.QuotaNode;
import org.astraea.gui.tab.health.HealthNode;
import org.astraea.gui.tab.topic.TopicNode;
import org.kordamp.ikonli.feather.Feather;

/**
 * Since the Java launcher checks if the main class extends javafx.application.Application, and in
 * that case it requires the JavaFX runtime available as modules (not as jars), a possible
 * workaround to make it work, should be adding a new Main class that will be the main class of your
 * project, and that class will be the one that calls your JavaFX Application class. FROM <a
 * href="https://stackoverflow.com/questions/52569724/javafx-11-create-a-jar-file-with-gradle">...</a>
 */
public class Main {
  public static void main(String[] args) {
    Application.launch(App.class, args);
  }

  /**
   * @return all pages of GUI. The order is the order of navigation.
   */
  public static List<Shell.Page> pages(Context context) {
    return List.of(
        new Shell.Page(
            "overview",
            "Overview",
            "the size and the health of cluster at a glance",
            Feather.HOME,
            "",
            OverviewNode.of(context)),
        new Shell.Page(
            "broker",
            "Brokers",
            "the brokers, their configs, metrics and data folders",
            Feather.SERVER,
            "Cluster",
            BrokerNode.of(context)),
        new Shell.Page(
            "quorum",
            "Quorum",
            "the controllers of KRaft, and the voters of metadata quorum",
            Feather.USERS,
            "Cluster",
            QuorumNode.of(context)),
        new Shell.Page(
            "feature",
            "Features",
            "the versions of features finalized by the cluster",
            Feather.FLAG,
            "Cluster",
            FeatureNode.of(context)),
        new Shell.Page(
            "topic",
            "Topics",
            "browse, create, alter and delete the topics, partitions and replicas",
            Feather.LAYERS,
            "Data",
            TopicNode.of(context)),
        new Shell.Page(
            "data",
            "Records",
            "read the latest records, write records, and generate test data",
            Feather.DATABASE,
            "Data",
            DataNode.of(context)),
        new Shell.Page(
            "client",
            "Clients",
            "the consumer groups, their lag, the producers and the transactions",
            Feather.MONITOR,
            "Data",
            ClientNode.of(context)),
        new Shell.Page(
            "connector",
            "Connectors",
            "the connectors, tasks and plugins of Kafka Connect",
            Feather.LINK,
            "Integration",
            ConnectorNode.of(context)),
        new Shell.Page(
            "quota",
            "Quotas",
            "the limits of connections, producers and consumers",
            Feather.SLIDERS,
            "Integration",
            QuotaNode.of(context)),
        new Shell.Page(
            "health",
            "Health",
            "the partitions and the topics which need attention",
            Feather.ACTIVITY,
            "Diagnostics",
            HealthNode.of(context)),
        new Shell.Page(
            "connection",
            "Connection",
            "choose the cluster to work with",
            Feather.POWER,
            "Application",
            ClusterNode.of(context)),
        new Shell.Page(
            "about",
            "About",
            "the version of this application, and the update",
            Feather.INFO,
            "Application",
            AboutNode.of(context)));
  }

  public static class App extends Application {

    private final Context context = new Context();

    private Stage stage;

    @Override
    public void start(Stage stage) {
      this.stage = stage;
      var preferences = Preferences.load();
      Ui.preferences(preferences);
      Ui.browser(url -> getHostServices().showDocument(url));
      Optional.ofNullable(Main.class.getResource("/astraea.css"))
          .ifPresent(css -> Ui.stylesheet(css.toExternalForm()));
      context.stage(stage);
      stage.setTitle("Astraea");
      var icon = Main.class.getResourceAsStream("/logo.png");
      if (icon != null) stage.getIcons().add(new Image(icon));

      var shell = Shell.of(context, pages(context));
      var scene = new Scene(shell.root(), 1280, 860);
      if (Ui.stylesheet() != null) scene.getStylesheets().add(Ui.stylesheet());
      shell.install(scene);
      shell.onTitle(stage::setTitle);

      restoreWindow(stage, preferences);
      stage.setMinWidth(900);
      stage.setMinHeight(600);
      stage.setScene(scene);
      stage.setOnCloseRequest(
          event -> {
            // the data of local cluster is deleted when the application is closed
            if (context.localClusterRunning()
                && !Dialogs.confirm(
                    shell.root(),
                    "Astraea",
                    "stop the local cluster and exit?",
                    "The local cluster started by this application is stopped, and its data is"
                        + " deleted.")) event.consume();
          });

      // the errors of background threads must not disappear silently
      Thread.setDefaultUncaughtExceptionHandler(
          (thread, error) -> {
            error.printStackTrace();
            try {
              Ui.notifier().error("unexpected error: " + Format.message(error), error);
            } catch (Throwable ignored) {
              // the handler must not throw
            }
          });
      stage.show();

      // connect to the cluster used last time
      if (preferences.get(Preferences.AUTO_CONNECT, false) && !preferences.connections().isEmpty())
        shell.submit("connection");
    }

    /** show the window on the place where users left it. */
    private static void restoreWindow(Stage stage, Preferences preferences) {
      var width = preferences.get(Preferences.WINDOW_WIDTH, 1280D);
      var height = preferences.get(Preferences.WINDOW_HEIGHT, 860D);
      stage.setWidth(Math.max(900, width));
      stage.setHeight(Math.max(600, height));
      var x = preferences.get(Preferences.WINDOW_X, Double.NaN);
      var y = preferences.get(Preferences.WINDOW_Y, Double.NaN);
      // the screen may be unplugged, so the position is used only if it is still visible
      if (!Double.isNaN(x)
          && !Double.isNaN(y)
          && !Screen.getScreensForRectangle(new Rectangle2D(x, y, 200, 100)).isEmpty()) {
        stage.setX(x);
        stage.setY(y);
      }
      if (preferences.get(Preferences.WINDOW_MAXIMIZED, false)) stage.setMaximized(true);
    }

    private void saveWindow() {
      if (stage == null) return;
      var preferences = Ui.preferences();
      preferences.set(Preferences.WINDOW_MAXIMIZED, stage.isMaximized());
      if (!stage.isMaximized() && !stage.isIconified()) {
        preferences.set(Preferences.WINDOW_X, stage.getX());
        preferences.set(Preferences.WINDOW_Y, stage.getY());
        preferences.set(Preferences.WINDOW_WIDTH, stage.getWidth());
        preferences.set(Preferences.WINDOW_HEIGHT, stage.getHeight());
      }
    }

    @Override
    public void stop() {
      saveWindow();
      context.close();
    }
  }
}
