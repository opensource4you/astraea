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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javafx.geometry.Side;
import javafx.scene.Node;
import org.astraea.common.DataRate;
import org.astraea.common.DataSize;
import org.astraea.common.FutureUtils;
import org.astraea.common.MapUtils;
import org.astraea.common.admin.Quota;
import org.astraea.common.admin.QuotaConfigs;
import org.astraea.gui.Context;
import org.astraea.gui.button.SelectBox;
import org.astraea.gui.pane.FirstPart;
import org.astraea.gui.pane.PaneBuilder;
import org.astraea.gui.pane.Slide;
import org.astraea.gui.text.EditableText;
import org.astraea.gui.text.TextInput;

public class QuotaNode {

  private static final String CONNECTION = "connection";
  private static final String PRODUCER = "producer";
  private static final String CONSUMER = "consumer";

  private static CompletionStage<Void> alterConnection(Context context, String ip, String rate) {
    if (ip == null && rate == null) return context.admin().unsetConnectionQuotas(Set.of());
    if (ip != null && rate != null)
      return context.admin().setConnectionQuotas(Map.of(ip, Integer.parseInt(rate)));
    if (ip != null) return context.admin().unsetConnectionQuotas(Set.of(ip));
    return context.admin().setConnectionQuota(Integer.parseInt(rate));
  }

  private static CompletionStage<Void> alterProducer(
      Context context, String clientId, String rate) {
    if (clientId == null && rate == null) return context.admin().unsetProducerQuotas(Set.of());
    if (clientId != null && rate != null)
      return context
          .admin()
          .setProducerQuotas(Map.of(clientId, DataRate.MB.of(Long.parseLong(rate))));
    if (clientId != null) return context.admin().unsetProducerQuotas(Set.of(clientId));
    return context.admin().setProducerQuota(DataRate.MB.of(Long.parseLong(rate)));
  }

  private static CompletionStage<Void> alterConsumer(
      Context context, String clientId, String rate) {
    if (clientId == null && rate == null) return context.admin().unsetConsumerQuotas(Set.of());
    if (clientId != null && rate != null)
      return context
          .admin()
          .setConsumerQuotas(Map.of(clientId, DataRate.MB.of(Long.parseLong(rate))));
    if (clientId != null) return context.admin().unsetConsumerQuotas(Set.of(clientId));
    return context.admin().setConsumerQuota(DataRate.MB.of(Long.parseLong(rate)));
  }

  /**
   * The three kinds of quota share the same form. The empty target means the default quota, and the
   * empty limit removes the quota.
   */
  private static Node alterNode(Context context) {
    var targetKey = "ip address (connection) or client id";
    var limitKey = "connections/second or MB/second";
    var firstPart =
        FirstPart.builder()
            .description(
                "Limit the rate of new connections by ip address, or the bytes produced (consumed)"
                    + " by client id. The connection quota is counted by connections per second,"
                    + " and the others are counted by MB per second.")
            .selectBox(SelectBox.single(List.of(CONNECTION, PRODUCER, CONSUMER), 3))
            .textInputs(
                List.of(
                    TextInput.of(
                        targetKey,
                        EditableText.singleLine()
                            .hint("empty means the default quota of all ips (or all clients)")
                            .build()),
                    TextInput.of(
                        limitKey,
                        EditableText.singleLine()
                            .onlyNumber()
                            .hint("empty removes the quota")
                            .build())))
            .clickName("ALTER")
            .tableRefresher(
                (argument, logger) -> {
                  var type = argument.selectedKeys().get(0);
                  var target = argument.nonEmptyTexts().get(targetKey);
                  var limit = argument.nonEmptyTexts().get(limitKey);
                  final CompletionStage<Void> result;
                  if (type.equals(CONNECTION)) result = alterConnection(context, target, limit);
                  else if (type.equals(PRODUCER)) result = alterProducer(context, target, limit);
                  else result = alterConsumer(context, target, limit);
                  return result.thenApply(
                      ignored -> {
                        var name = type + " quota of " + (target == null ? "default" : target);
                        logger.log(
                            limit == null
                                ? "succeed to remove the " + name
                                : "succeed to set the " + name + " to " + limit);
                        return List.of();
                      });
                })
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }

  static LinkedHashMap<String, Object> basicResult(Quota quota) {
    return MapUtils.of(
        "entity",
        quota.targetKey(),
        "name",
        quota.targetValue() == null ? "<default>" : quota.targetValue(),
        "limit",
        quota.limitKey(),
        "value",
        quota.limitKey().equals(QuotaConfigs.PRODUCER_BYTE_RATE_CONFIG)
                || quota.limitKey().equals(QuotaConfigs.CONSUMER_BYTE_RATE_CONFIG)
            ? DataSize.Byte.of((long) quota.limitValue())
            : quota.limitValue());
  }

  private static Node basicNode(Context context) {
    var firstPart =
        FirstPart.builder()
            .clickName("REFRESH")
            .empty("No quotas", "The cluster has no quota. Use the alter tab to add one.")
            .tableRefresher(
                (argument, logger) ->
                    FutureUtils.combine(
                        context.admin().quotas(Set.of(QuotaConfigs.IP)),
                        context.admin().quotas(Set.of(QuotaConfigs.CLIENT_ID)),
                        (q0, q1) ->
                            Stream.concat(q0.stream(), q1.stream())
                                .map(QuotaNode::basicResult)
                                .collect(Collectors.toList())))
            .build();
    return PaneBuilder.of().firstPart(firstPart).build();
  }

  public static Node of(Context context) {
    return Slide.of(
            Side.TOP, MapUtils.of("quotas", basicNode(context), "alter", alterNode(context)))
        .node();
  }
}
