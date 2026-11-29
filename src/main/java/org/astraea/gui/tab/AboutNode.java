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

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javafx.scene.Node;
import org.astraea.common.MapUtils;
import org.astraea.common.VersionUtils;
import org.astraea.gui.Context;
import org.astraea.gui.button.SelectBox;
import org.astraea.gui.pane.FirstPart;
import org.astraea.gui.pane.PaneBuilder;

public class AboutNode {

  private enum Info {
    Version(
        "版本",
        List.of(
            MapUtils.of(
                "version",
                VersionUtils.VERSION,
                "revision",
                VersionUtils.REVISION,
                "build date",
                VersionUtils.DATE,
                "web site",
                "https://github.com/opensource4you/astraea"))),
    Author(
        "維護者",
        List.of(
            MapUtils.of(
                "name",
                "Claude",
                "職責",
                "唯一的維護者，不用睡覺也不領薪水",
                "備註",
                "review 還是得找人類，歷代人類維護者請見 README")));

    private final String display;

    private final List<Map<String, Object>> tables;

    Info(String display, List<Map<String, Object>> tables) {
      this.display = display;
      this.tables = tables;
    }

    @Override
    public String toString() {
      return display;
    }
  }

  public static Node of(Context ignored) {
    var firstPart =
        FirstPart.builder()
            .selectBox(
                SelectBox.single(
                    Arrays.stream(Info.values()).map(Info::toString).collect(Collectors.toList()),
                    Info.values().length))
            .clickName("DISPLAY")
            .tableRefresher(
                (argument, logger) ->
                    CompletableFuture.completedFuture(
                        argument.selectedKeys().stream()
                            .flatMap(
                                name ->
                                    Arrays.stream(Info.values())
                                        .filter(c -> c.toString().equals(name)))
                            .findFirst()
                            .orElse(Info.Version)
                            .tables))
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }
}
