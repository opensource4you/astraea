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
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import javafx.stage.Stage;
import org.astraea.common.admin.Admin;
import org.astraea.common.admin.Broker;
import org.astraea.common.connector.ConnectorClient;
import org.astraea.common.metrics.JndiClient;
import org.astraea.it.BrokerCluster;

public class Context {
  private final AtomicReference<Admin> adminReference = new AtomicReference<>();

  private final AtomicReference<ConnectorClient> connectorClientReference = new AtomicReference<>();

  private Stage stage;

  private volatile Clients<Integer> brokerClients;

  private volatile Clients<String> workerClients;

  private BrokerCluster localCluster;

  // the description of connected cluster. null means there is no connection
  private volatile String cluster;

  private volatile int brokers;

  private final List<Runnable> connectionListeners = new CopyOnWriteArrayList<>();

  public Context() {}

  public Context(Admin admin) {
    adminReference.set(admin);
  }

  /**
   * start the local cluster if it is not running.
   *
   * @return the bootstrap servers of local cluster
   */
  public synchronized String localCluster() {
    if (localCluster == null) localCluster = BrokerCluster.of(1, Map.of());
    return localCluster.bootstrapServers();
  }

  /**
   * @return true if the local cluster is started by this application
   */
  public synchronized boolean localClusterRunning() {
    return localCluster != null;
  }

  public synchronized void close() {
    disconnect();
    if (localCluster != null) localCluster.close();
    localCluster = null;
  }

  /** close all clients. The local cluster keeps running, so users can connect to it again. */
  public void disconnect() {
    var admin = adminReference.getAndSet(null);
    if (admin != null) admin.close();
    connectorClientReference.set(null);
    if (brokerClients != null) brokerClients.clients.values().forEach(JndiClient::close);
    brokerClients = null;
    if (workerClients != null) workerClients.clients.values().forEach(JndiClient::close);
    workerClients = null;
    cluster = null;
    brokers = 0;
    connectionListeners.forEach(Runnable::run);
  }

  /**
   * the admin is ready, so the main window can show the cluster.
   *
   * @param cluster the description of cluster shown to users
   * @param brokers the number of brokers
   */
  public void connected(String cluster, int brokers) {
    this.cluster = cluster;
    this.brokers = brokers;
    connectionListeners.forEach(Runnable::run);
  }

  /**
   * @return the description of connected cluster, or empty if there is no connection
   */
  public Optional<String> cluster() {
    return Optional.ofNullable(cluster);
  }

  /**
   * @return the number of brokers known when connecting to the cluster
   */
  public int brokers() {
    return brokers;
  }

  /**
   * @param listener called when the connection is created or closed. It may be called by any
   *     thread.
   */
  public void onConnectionChange(Runnable listener) {
    connectionListeners.add(listener);
  }

  public void stage(Stage stage) {
    this.stage = stage;
  }

  public Stage stage() {
    return Objects.requireNonNull(stage);
  }

  public void replace(Admin admin) {
    var previous = adminReference.getAndSet(admin);
    if (previous != null) previous.close();
  }

  public void replace(ConnectorClient connectorClient) {
    connectorClientReference.getAndSet(connectorClient);
  }

  public void brokerJmxPort(int brokerJmxPort) {
    if (brokerClients != null) brokerClients.clients.values().forEach(JndiClient::close);
    brokerClients = new Clients<>(brokerJmxPort);
  }

  public void workerJmxPort(int workerJmxPort) {
    if (workerClients != null) workerClients.clients.values().forEach(JndiClient::close);
    workerClients = new Clients<>(workerJmxPort);
  }

  @SuppressWarnings("resource")
  public Map<Integer, JndiClient> addBrokerClients(List<Broker> brokers) {
    if (brokerClients == null) return Map.of();
    brokers.forEach(
        n ->
            brokerClients.clients.computeIfAbsent(
                n.id(), ignored -> JndiClient.of(n.host(), brokerClients.jmxPort)));
    return Map.copyOf(brokerClients.clients);
  }

  @SuppressWarnings("resource")
  public Map<String, JndiClient> addWorkerClients(Set<String> hostnames) {
    if (workerClients == null) return Map.of();
    hostnames.forEach(
        n ->
            workerClients.clients.computeIfAbsent(
                n, ignored -> JndiClient.of(n, workerClients.jmxPort)));
    return Map.copyOf(workerClients.clients);
  }

  public Admin admin() {
    var admin = adminReference.get();
    if (admin == null)
      throw new NotConnectedException(
          "Choose a cluster on the connection page, and then this page shows its data.");
    return admin;
  }

  public ConnectorClient connectorClient() {
    var connectorClient = connectorClientReference.get();
    if (connectorClient == null)
      throw new NotConnectedException(
          "Kafka Connect is not set",
          "Fill the url of Kafka Connect on the connection page, and then this page shows the"
              + " connectors.");
    return connectorClient;
  }

  public Map<Integer, JndiClient> brokerClients() {
    if (brokerClients == null) return Map.of();
    return Map.copyOf(brokerClients.clients);
  }

  public Map<String, JndiClient> workerClients() {
    if (workerClients == null) return Map.of();
    return Map.copyOf(workerClients.clients);
  }

  private static class Clients<T extends Comparable<T>> {
    private final int jmxPort;
    private final Map<T, JndiClient> clients = new ConcurrentHashMap<>();

    Clients(int jmxPort) {
      this.jmxPort = jmxPort;
    }
  }
}
