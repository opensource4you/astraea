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
package org.astraea.gui.tab;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import javafx.application.Platform;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.control.Alert;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonType;
import javafx.scene.control.Hyperlink;
import javafx.scene.control.Label;
import javafx.scene.image.Image;
import javafx.scene.image.ImageView;
import javafx.scene.layout.HBox;
import javafx.scene.layout.VBox;
import org.astraea.common.MapUtils;
import org.astraea.common.VersionUtils;
import org.astraea.gui.Context;
import org.astraea.gui.Ui;
import org.astraea.gui.Updater;
import org.astraea.gui.pane.Dialogs;
import org.astraea.gui.pane.FirstPart;
import org.astraea.gui.pane.PaneBuilder;
import org.astraea.gui.pane.SecondPart;

public class AboutNode {

  static final String ITEM_KEY = "item";
  static final String VALUE_KEY = "value";
  static final String LATEST_KEY = "latest build";

  /**
   * @param latest the description of latest build
   * @return all information about this application
   */
  static List<Map<String, Object>> result(String latest) {
    var items = new LinkedHashMap<String, Object>();
    items.put("version", VersionUtils.VERSION);
    items.put("revision", VersionUtils.REVISION);
    items.put("build date", VersionUtils.DATE);
    items.put(LATEST_KEY, latest);
    items.put("java", Runtime.version().toString());
    items.put(
        "file", Updater.runningJar().map(p -> p.toAbsolutePath().toString()).orElse("not a jar"));
    items.put("web site", "https://github.com/opensource4you/astraea");
    items.put("download", Updater.RELEASE_PAGE);
    items.put("maintainer", "Claude（唯一的維護者，不用睡覺也不領薪水）");
    items.put("note", "review 還是得找人類，歷代人類維護者請見 README");
    var rows = new ArrayList<Map<String, Object>>();
    items.forEach(
        (item, value) -> {
          var row = new LinkedHashMap<String, Object>();
          row.put(ITEM_KEY, item);
          row.put(VALUE_KEY, value);
          rows.add(row);
        });
    return rows;
  }

  /**
   * @return the description of latest build. The failure is a part of description, since the page
   *     must be available without network.
   */
  private static CompletionStage<String> latest() {
    var jar = Updater.runningJar();
    if (jar.isEmpty())
      return CompletableFuture.completedFuture(
          "unknown. The update is available only when running the jar");
    return Updater.latest()
        .thenApply(
            build ->
                Updater.upToDate(jar.get(), build)
                    ? "up to date"
                    : "new build is available (uploaded at "
                        + build.updatedAt()
                        + "). Click UPDATE to install it")
        .exceptionally(e -> "unknown. Failed to check: " + message(e));
  }

  private static String message(Throwable e) {
    var cause = e.getCause() != null ? e.getCause() : e;
    return cause.getMessage() != null ? cause.getMessage() : cause.toString();
  }

  private static CompletionStage<Boolean> confirm(Updater.Build build) {
    var result = new CompletableFuture<Boolean>();
    Platform.runLater(
        () -> {
          try {
            var alert = new Alert(Alert.AlertType.CONFIRMATION);
            Dialogs.style(alert, null);
            alert.setTitle("UPDATE");
            alert.setHeaderText("download the latest build and restart?");
            alert.setContentText(
                "The build uploaded at "
                    + build.updatedAt()
                    + " replaces the running file.\n"
                    + "The application is restarted, so the local cluster is stopped.");
            // restarting stops the local cluster, so pressing ENTER must not run it
            ((Button) alert.getDialogPane().lookupButton(ButtonType.OK)).setDefaultButton(false);
            ((Button) alert.getDialogPane().lookupButton(ButtonType.CANCEL)).setDefaultButton(true);
            result.complete(alert.showAndWait().filter(b -> b == ButtonType.OK).isPresent());
          } catch (Throwable e) {
            result.completeExceptionally(e);
          }
        });
    return result;
  }

  public static Node of(Context ignored) {
    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .tableRefresher((argument, logger) -> latest().thenApply(AboutNode::result))
            .build();
    var secondPart =
        SecondPart.builder()
            .buttonName("UPDATE")
            // the update is not related to the rows
            .global()
            // the update has its own question
            .selfConfirmed()
            .action(
                (items, inputs, logger) -> {
                  var jar =
                      Updater.runningJar()
                          .orElseThrow(
                              () ->
                                  new IllegalArgumentException(
                                      "the update is available only when running the jar."
                                          + " Please download the latest build from "
                                          + Updater.RELEASE_PAGE));
                  return Updater.latest()
                      .thenCompose(
                          build -> {
                            if (Updater.upToDate(jar, build)) {
                              logger.log("this is already the latest build");
                              return CompletableFuture.<Void>completedFuture(null);
                            }
                            return confirm(build)
                                .thenCompose(
                                    accepted -> {
                                      if (!accepted)
                                        return CompletableFuture.<Void>completedFuture(null);
                                      logger.log("downloading " + build.url());
                                      return Updater.replace(jar, build)
                                          .thenAccept(
                                              replaced -> {
                                                logger.log("updated. restarting ...");
                                                Updater.restart(replaced);
                                              });
                                    });
                          });
                })
            .build();
    return PaneBuilder.of().top(header()).firstPart(firstPart).secondPart(secondPart).build();
  }

  private static Node header() {
    var logo = new ImageView();
    var resource = AboutNode.class.getResource("/logo.png");
    if (resource != null) logo.setImage(new Image(resource.toExternalForm(), 72, 72, true, true));
    var name = new Label("Astraea");
    name.getStyleClass().add("about-name");
    var slogan = new Label("A desktop tool to look after Apache Kafka clusters");
    slogan.getStyleClass().add("text-muted");
    var version = new Label("version " + VersionUtils.VERSION + " (" + VersionUtils.REVISION + ")");
    version.getStyleClass().addAll("text-muted", "mono");
    var links = new HBox(16);
    MapUtils.of(
            "Web site",
            "https://github.com/opensource4you/astraea",
            "Documents",
            "https://github.com/opensource4you/astraea/blob/main/docs/gui/README.md",
            "Report an issue",
            "https://github.com/opensource4you/astraea/issues",
            "Download",
            Updater.RELEASE_PAGE)
        .forEach(
            (text, url) -> {
              var link = new Hyperlink(text);
              link.setOnAction(e -> Ui.browse(url));
              links.getChildren().add(link);
            });
    var texts = new VBox(4, name, slogan, version, links);
    var box = new HBox(20, logo, texts);
    box.setAlignment(Pos.CENTER_LEFT);
    box.getStyleClass().addAll("card", "about-card");
    return box;
  }
}
