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

import java.util.Optional;
import javafx.application.Application;
import javafx.geometry.Side;
import javafx.scene.Scene;
import javafx.stage.Stage;
import org.astraea.common.MapUtils;
import org.astraea.gui.pane.Slide;
import org.astraea.gui.tab.AboutNode;
import org.astraea.gui.tab.BrokerNode;
import org.astraea.gui.tab.ClientNode;
import org.astraea.gui.tab.ClusterNode;
import org.astraea.gui.tab.ConnectorNode;
import org.astraea.gui.tab.FeatureNode;
import org.astraea.gui.tab.QuorumNode;
import org.astraea.gui.tab.QuotaNode;
import org.astraea.gui.tab.health.HealthNode;
import org.astraea.gui.tab.topic.TopicNode;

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

  public static class App extends Application {

    private final Context context = new Context();

    @Override
    public void start(Stage stage) {
      context.stage(stage);
      stage.setTitle("Astraea");
      stage.setHeight(900);
      stage.setWidth(1200);
      var scene =
          new Scene(
              Slide.of(
                      Side.TOP,
                      MapUtils.of(
                          "cluster",
                          ClusterNode.of(context),
                          "broker",
                          BrokerNode.of(context),
                          "quorum",
                          QuorumNode.of(context),
                          "feature",
                          FeatureNode.of(context),
                          "topic",
                          TopicNode.of(context),
                          "client",
                          ClientNode.of(context),
                          "connector",
                          ConnectorNode.of(context),
                          "quota",
                          QuotaNode.of(context),
                          "health",
                          HealthNode.of(context),
                          "about",
                          AboutNode.of(context)))
                  .node(),
              300,
              300);
      scene.getRoot().getStyleClass().add("main-tabs");
      Optional.ofNullable(Main.class.getResource("/astraea.css"))
          .ifPresent(css -> scene.getStylesheets().add(css.toExternalForm()));
      stage.setScene(scene);
      stage.show();
    }

    @Override
    public void stop() {
      context.close();
    }
  }
}
