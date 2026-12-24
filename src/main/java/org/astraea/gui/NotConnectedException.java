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

/**
 * The cluster (or the service needed by the page) is not chosen yet. The pages show the way to
 * connect instead of the error.
 */
public class NotConnectedException extends IllegalArgumentException {
  private final String title;

  public NotConnectedException(String message) {
    this("Not connected", message);
  }

  public NotConnectedException(String title, String message) {
    super(message);
    this.title = title;
  }

  /**
   * @return the short description of missing connection
   */
  public String title() {
    return title;
  }
}
