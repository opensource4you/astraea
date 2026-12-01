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

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import javafx.application.Platform;

/**
 * Replace the running jar by the latest build. The builds of main branch are uploaded to the
 * "snapshot" release with fixed names, so the latest build is always available by the same link.
 */
public final class Updater {

  public static final String RELEASE_PAGE =
      "https://github.com/opensource4you/astraea/releases/tag/snapshot";

  private static final String RELEASE_API =
      "https://api.github.com/repos/opensource4you/astraea/releases/tags/snapshot";

  /**
   * @param name of file
   * @param url to download the file
   * @param digest the sha256 of file. The format is "sha256:hex"
   * @param updatedAt the time of uploading the file
   */
  public record Build(String name, String url, String digest, String updatedAt) {}

  /**
   * @return the jar file running this application, or empty if the application is not launched from
   *     a jar
   */
  public static Optional<Path> runningJar() {
    try {
      var source = Updater.class.getProtectionDomain().getCodeSource();
      if (source == null) return Optional.empty();
      var path = Path.of(source.getLocation().toURI());
      return Files.isRegularFile(path) && path.getFileName().toString().endsWith(".jar")
          ? Optional.of(path)
          : Optional.empty();
    } catch (Exception e) {
      return Optional.empty();
    }
  }

  /**
   * @param os the name of operating system
   * @return the file built for the operating system. The jar includes the native libraries of
   *     JavaFX, so each operating system has its own file.
   */
  static String assetName(String os) {
    var name = os.toLowerCase(Locale.ROOT);
    if (name.contains("win")) return "astraea-gui-windows.jar";
    if (name.contains("mac") || name.contains("darwin")) return "astraea-gui-mac.jar";
    return "astraea-gui-linux.jar";
  }

  /**
   * @param json the response of GitHub release API
   * @param assetName the file to find
   * @return the build described by the json
   */
  static Build parse(String json, String assetName) {
    try {
      var assets = new ObjectMapper().readTree(json).path("assets");
      for (var asset : assets) {
        if (!assetName.equals(asset.path("name").asText())) continue;
        return new Build(
            assetName,
            asset.path("browser_download_url").asText(),
            asset.path("digest").asText(),
            asset.path("updated_at").asText());
      }
    } catch (IOException e) {
      throw new IllegalArgumentException("failed to read the release: " + e.getMessage());
    }
    throw new IllegalArgumentException(assetName + " is not in the release");
  }

  /**
   * @return the sha256 of file. The format is "sha256:hex", which is same as GitHub release API
   */
  static String digest(Path file) {
    try (var input = Files.newInputStream(file)) {
      var digest = MessageDigest.getInstance("SHA-256");
      var buffer = new byte[1024 * 1024];
      for (var n = input.read(buffer); n >= 0; n = input.read(buffer)) digest.update(buffer, 0, n);
      return "sha256:" + HexFormat.of().formatHex(digest.digest());
    } catch (Exception e) {
      throw new IllegalStateException("failed to read " + file, e);
    }
  }

  private static HttpClient client() {
    return HttpClient.newBuilder()
        .followRedirects(HttpClient.Redirect.ALWAYS)
        .connectTimeout(Duration.ofSeconds(10))
        .build();
  }

  /**
   * @return the latest build for this operating system
   */
  public static CompletionStage<Build> latest() {
    // the API fails occasionally, so it is worth trying again
    return latest(1);
  }

  private static CompletionStage<Build> latest(int retries) {
    var request =
        HttpRequest.newBuilder(URI.create(RELEASE_API))
            .header("Accept", "application/vnd.github+json")
            .timeout(Duration.ofSeconds(15))
            .build();
    return client()
        .sendAsync(request, HttpResponse.BodyHandlers.ofString())
        .thenCompose(
            response -> {
              if (response.statusCode() >= 500 && retries > 0) return latest(retries - 1);
              if (response.statusCode() != 200)
                throw new IllegalArgumentException(
                    "failed to check the latest build. http code: " + response.statusCode());
              return CompletableFuture.completedFuture(
                  parse(response.body(), assetName(System.getProperty("os.name", ""))));
            });
  }

  /**
   * @return true if the file is same as the build
   */
  public static boolean upToDate(Path jar, Build build) {
    return digest(jar).equalsIgnoreCase(build.digest());
  }

  /**
   * download the build and then replace the jar by it. The downloaded file is verified by the
   * digest, so the broken file never replaces the jar.
   *
   * @return the replaced jar
   */
  public static CompletionStage<Path> replace(Path jar, Build build) {
    var downloaded = jar.resolveSibling(jar.getFileName() + ".download");
    var request = HttpRequest.newBuilder(URI.create(build.url())).build();
    return client()
        .sendAsync(request, HttpResponse.BodyHandlers.ofFile(downloaded))
        .thenApply(
            response -> {
              try {
                if (response.statusCode() != 200)
                  throw new IllegalArgumentException(
                      "failed to download "
                          + build.url()
                          + ". http code: "
                          + response.statusCode());
                if (!digest(downloaded).equalsIgnoreCase(build.digest()))
                  throw new IllegalArgumentException(
                      "the downloaded file is broken. Please try again");
                try {
                  Files.move(downloaded, jar, StandardCopyOption.REPLACE_EXISTING);
                } catch (IOException e) {
                  // Windows does not allow replacing the running file
                  var kept = jar.resolveSibling(build.name() + ".new");
                  Files.move(downloaded, kept, StandardCopyOption.REPLACE_EXISTING);
                  throw new IllegalArgumentException(
                      "the running file can't be replaced. The latest build is saved to "
                          + kept
                          + ", please replace "
                          + jar.getFileName()
                          + " by it after closing the application");
                }
                return jar;
              } catch (IOException e) {
                throw new IllegalArgumentException("failed to save the file: " + e.getMessage());
              } finally {
                try {
                  Files.deleteIfExists(downloaded);
                } catch (IOException ignored) {
                  // nothing to do
                }
              }
            });
  }

  /**
   * start a new process to run the jar, and then close this application.
   *
   * @param jar to run
   */
  public static void restart(Path jar) {
    var command = new ArrayList<String>();
    var launcher = System.getProperty("jpackage.app-path");
    if (launcher != null) {
      // the application image has its own launcher which knows how to run the jar
      command.add(launcher);
    } else {
      command.add(
          ProcessHandle.current()
              .info()
              .command()
              .orElse(Path.of(System.getProperty("java.home"), "bin", "java").toString()));
      command.addAll(ManagementFactory.getRuntimeMXBean().getInputArguments());
      command.add("-jar");
      command.add(jar.toAbsolutePath().toString());
    }
    try {
      new ProcessBuilder(command).inheritIO().start();
    } catch (IOException e) {
      throw new IllegalStateException(
          "the file is updated, but failed to restart. Please restart it manually", e);
    }
    Platform.exit();
    // the threads of local cluster may keep the process alive
    var killer =
        new Thread(
            () -> {
              try {
                Thread.sleep(5000);
              } catch (InterruptedException ignored) {
                // exit anyway
              }
              System.exit(0);
            });
    killer.setDaemon(true);
    killer.start();
  }

  private Updater() {}
}
