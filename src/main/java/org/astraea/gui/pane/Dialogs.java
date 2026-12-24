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
import javafx.scene.control.Alert;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonType;
import javafx.scene.control.Dialog;
import javafx.scene.control.Label;
import javafx.scene.control.TextField;
import javafx.scene.layout.VBox;
import javafx.stage.Window;
import org.astraea.gui.Preferences;
import org.astraea.gui.Ui;

/** The helpers to show the dialogs having the same look as the main window. */
public final class Dialogs {

  /**
   * apply the styles of main window to the dialog.
   *
   * @param owner a node of the window showing the dialog. null means the focused window
   */
  public static void style(Dialog<?> dialog, Node owner) {
    if (owner != null && owner.getScene() != null && owner.getScene().getWindow() != null)
      dialog.initOwner(owner.getScene().getWindow());
    else
      Window.getWindows().stream()
          .filter(Window::isFocused)
          .findFirst()
          .ifPresent(dialog::initOwner);
    var stylesheet = Ui.stylesheet();
    if (stylesheet != null) dialog.getDialogPane().getStylesheets().add(stylesheet);
    dialog.getDialogPane().getStyleClass().add("astraea-dialog");
    // the colors of this application are defined by the class of theme
    dialog
        .getDialogPane()
        .getStyleClass()
        .add("theme-" + Ui.preferences().get(Preferences.THEME, "dark"));
    Ui.preferences()
        .get(Preferences.FONT_SIZE)
        .ifPresent(size -> dialog.getDialogPane().setStyle("-fx-font-size: " + size + "px;"));
  }

  /**
   * @return true if users accept the question
   */
  public static boolean confirm(Node owner, String title, String header, String content) {
    var alert = new Alert(Alert.AlertType.CONFIRMATION);
    style(alert, owner);
    alert.setTitle(title);
    alert.setHeaderText(header);
    alert.setContentText(content);
    // the action can't be undone, so pressing ENTER must not run it
    ((Button) alert.getDialogPane().lookupButton(ButtonType.OK)).setDefaultButton(false);
    ((Button) alert.getDialogPane().lookupButton(ButtonType.CANCEL)).setDefaultButton(true);
    return alert.showAndWait().filter(button -> button == ButtonType.OK).isPresent();
  }

  /**
   * ask users to type the word before running the dangerous action, so the action is not executed
   * by a wrong click.
   *
   * @param word to type
   * @return true if users type the word and accept the question
   */
  public static boolean confirmByTyping(
      Node owner, String title, String header, String content, String word) {
    var alert = new Alert(Alert.AlertType.WARNING);
    style(alert, owner);
    alert.getButtonTypes().setAll(ButtonType.OK, ButtonType.CANCEL);
    alert.setTitle(title);
    alert.setHeaderText(header);
    var detail = new Label(content);
    detail.setWrapText(true);
    var hint = new Label("This can't be undone. Type \"" + word + "\" to confirm.");
    hint.getStyleClass().add("text-muted");
    var field = new TextField();
    field.setPromptText(word);
    var box = new VBox(10, detail, hint, field);
    box.setPrefWidth(480);
    alert.getDialogPane().setContent(box);
    var ok = (Button) alert.getDialogPane().lookupButton(ButtonType.OK);
    ok.setDefaultButton(false);
    ok.getStyleClass().add("danger");
    ok.setDisable(true);
    field
        .textProperty()
        .addListener(
            (o, previous, now) -> ok.setDisable(now == null || !now.trim().equalsIgnoreCase(word)));
    ((Button) alert.getDialogPane().lookupButton(ButtonType.CANCEL)).setDefaultButton(true);
    javafx.application.Platform.runLater(field::requestFocus);
    return alert.showAndWait().filter(button -> button == ButtonType.OK).isPresent();
  }

  private Dialogs() {}
}
