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
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class UpdaterTest {

  @Test
  void testAssetName() {
    Assertions.assertEquals("astraea-gui-linux.jar", Updater.assetName("Linux"));
    Assertions.assertEquals("astraea-gui-mac.jar", Updater.assetName("Mac OS X"));
    Assertions.assertEquals("astraea-gui-windows.jar", Updater.assetName("Windows 11"));
  }

  @Test
  void testParse() {
    var json =
        """
        {"tag_name":"snapshot","assets":[
          {"name":"astraea-gui-mac.jar","browser_download_url":"https://example/mac",
           "digest":"sha256:aa","updated_at":"2026-12-01T18:17:36Z"},
          {"name":"astraea-gui-linux.jar","browser_download_url":"https://example/linux",
           "digest":"sha256:bb","updated_at":"2026-12-01T18:14:01Z"}]}
        """;
    var build = Updater.parse(json, "astraea-gui-linux.jar");
    Assertions.assertEquals("https://example/linux", build.url());
    Assertions.assertEquals("sha256:bb", build.digest());
    Assertions.assertEquals("2026-12-01T18:14:01Z", build.updatedAt());
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> Updater.parse(json, "astraea-gui-windows.jar"));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> Updater.parse("not json", "astraea-gui-linux.jar"));
  }

  @Test
  void testDigest() throws Exception {
    var file = Files.createTempFile("astraea", ".jar");
    try {
      Files.writeString(file, "abc");
      // the well-known sha256 of "abc"
      Assertions.assertEquals(
          "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
          Updater.digest(file));
      Assertions.assertTrue(
          Updater.upToDate(
              file,
              new Updater.Build(
                  "a",
                  "b",
                  "SHA256:BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD",
                  "c")));
      Assertions.assertFalse(Updater.upToDate(file, new Updater.Build("a", "b", "sha256:00", "c")));
    } finally {
      Files.deleteIfExists(file);
    }
  }
}
