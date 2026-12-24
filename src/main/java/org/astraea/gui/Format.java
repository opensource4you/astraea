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

import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.astraea.common.DataSize;

/**
 * The helpers to show the values to users. All methods are pure functions, so they are easy to
 * test.
 */
public final class Format {

  public static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

  /** the numbers of those columns are identifiers, so the thousands separator is useless */
  private static final List<String> IDENTIFIER_WORDS =
      List.of(
          "id", "port", "partition", "epoch", "broker", "leader", "coordinator", "version", "node");

  private static final Pattern DANGER =
      Pattern.compile(
          "\\b(error|dead|failed|failure|offline|unassigned|destroyed|lost)\\b",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern WARNING =
      Pattern.compile(
          "\\b(warning|empty|paused|adding|removing|future|restarting|assigning|reconciling|unknown)\\b"
              + "|rebalanc|prepar",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern SUCCESS =
      Pattern.compile(
          "\\b(ok|stable|running|finalized|leader|sync|voter|ongoing|alive)\\b|^complete",
          Pattern.CASE_INSENSITIVE);

  public static boolean identifier(String key) {
    var words = Arrays.asList(key.toLowerCase(Locale.ROOT).split("[^a-z]+"));
    return IDENTIFIER_WORDS.stream().anyMatch(words::contains);
  }

  /**
   * @param key the name of column
   * @param value to show
   * @return the text shown to users
   */
  public static String text(String key, Object value) {
    if (value == null) return "";
    if (value instanceof LocalDateTime time) return TIME.format(time);
    if (value instanceof Double || value instanceof Float) {
      var number = ((Number) value).doubleValue();
      if (Double.isNaN(number) || Double.isInfinite(number)) return String.valueOf(number);
      if (number == Math.rint(number) && Math.abs(number) < 1e15)
        return integer(key, (long) number);
      var abs = Math.abs(number);
      if (abs >= 100) return String.format(Locale.ROOT, "%,.1f", number);
      if (abs >= 1) return String.format(Locale.ROOT, "%,.2f", number);
      return String.format(Locale.ROOT, "%.4f", number);
    }
    if (value instanceof Long
        || value instanceof Integer
        || value instanceof Short
        || value instanceof Byte) return integer(key, ((Number) value).longValue());
    return value.toString();
  }

  private static String integer(String key, long value) {
    return identifier(key) || Math.abs(value) < 10000
        ? String.valueOf(value)
        : String.format(Locale.ROOT, "%,d", value);
  }

  /**
   * @return the text used by clipboard and files. It has no thousands separator, so other tools can
   *     parse it.
   */
  public static String raw(Object value) {
    if (value == null) return "";
    if (value instanceof LocalDateTime time) return TIME.format(time);
    return value.toString();
  }

  /**
   * @return true if the value should be aligned to right
   */
  public static boolean numeric(Object value) {
    return value instanceof Number || value instanceof DataSize;
  }

  private static boolean empty(Object value) {
    return value == null || (value instanceof String text && text.isEmpty());
  }

  private static OptionalDouble number(String text) {
    if (text.isEmpty()) return OptionalDouble.empty();
    var first = text.charAt(0);
    if (!(Character.isDigit(first) || first == '-' || first == '+' || first == '.'))
      return OptionalDouble.empty();
    try {
      return OptionalDouble.of(
          Double.parseDouble(text.endsWith("%") ? text.substring(0, text.length() - 1) : text));
    } catch (NumberFormatException e) {
      return OptionalDouble.empty();
    }
  }

  /**
   * compare the values by their meaning instead of their text. For example, 9GB is bigger than
   * 10MB. The empty values are always the last (in ascending order).
   */
  public static int compare(Object left, Object right) {
    var leftEmpty = empty(left);
    var rightEmpty = empty(right);
    if (leftEmpty || rightEmpty) return leftEmpty == rightEmpty ? 0 : leftEmpty ? 1 : -1;
    if (left instanceof Number l && right instanceof Number r)
      return Double.compare(l.doubleValue(), r.doubleValue());
    if (left instanceof DataSize l && right instanceof DataSize r) return l.compareTo(r);
    if (left instanceof LocalDateTime l && right instanceof LocalDateTime r) return l.compareTo(r);
    if (left instanceof Boolean l && right instanceof Boolean r) return Boolean.compare(l, r);
    var leftText = left.toString();
    var rightText = right.toString();
    var leftNumber = number(leftText);
    var rightNumber = number(rightText);
    if (leftNumber.isPresent() && rightNumber.isPresent())
      return Double.compare(leftNumber.getAsDouble(), rightNumber.getAsDouble());
    var result = leftText.compareToIgnoreCase(rightText);
    return result != 0 ? result : leftText.compareTo(rightText);
  }

  /**
   * @return the description like "3 minutes ago"
   */
  public static String relative(LocalDateTime time, LocalDateTime now) {
    var duration = Duration.between(time, now);
    var future = duration.isNegative();
    var seconds = Math.abs(duration.getSeconds());
    if (seconds < 5) return "just now";
    final String amount;
    if (seconds < 60) amount = plural(seconds, "second");
    else if (seconds < 3600) amount = plural(seconds / 60, "minute");
    else if (seconds < 86400) amount = plural(seconds / 3600, "hour");
    else amount = plural(seconds / 86400, "day");
    return future ? "in " + amount : amount + " ago";
  }

  public static String plural(long count, String noun) {
    return count + " " + noun + (count == 1 ? "" : "s");
  }

  /**
   * @return the name of style used to show the value. It is empty if the value has no special
   *     style.
   */
  public static String tone(String key, Object value) {
    if (value instanceof Boolean flag) return flag ? "true" : "false";
    if (!(value instanceof String) && !(value instanceof Enum<?>)) return "";
    var lowerKey = key.toLowerCase(Locale.ROOT);
    if (!(lowerKey.equals("state")
        || lowerKey.equals("status")
        || lowerKey.equals("role")
        || lowerKey.endsWith(" state")
        || lowerKey.endsWith(" status"))) return "";
    var text = value.toString();
    if (DANGER.matcher(text).find()) return "danger";
    if (WARNING.matcher(text).find()) return "warning";
    if (SUCCESS.matcher(text).find()) return "success";
    return "";
  }

  // ---------------------------------[export]---------------------------------//

  /**
   * @return all keys of rows. The order is the order of appearance.
   */
  public static List<String> keys(List<Map<String, Object>> rows) {
    return List.copyOf(
        rows.stream()
            .flatMap(row -> row.keySet().stream())
            .collect(Collectors.toCollection(LinkedHashSet::new)));
  }

  static String csvCell(String text) {
    if (text.contains(",") || text.contains("\"") || text.contains("\n") || text.contains("\r"))
      return "\"" + text.replace("\"", "\"\"") + "\"";
    return text;
  }

  public static String csv(List<Map<String, Object>> rows) {
    var keys = keys(rows);
    var builder = new StringBuilder();
    builder
        .append(keys.stream().map(Format::csvCell).collect(Collectors.joining(",")))
        .append("\n");
    rows.forEach(
        row ->
            builder
                .append(
                    keys.stream()
                        .map(key -> csvCell(raw(row.get(key))))
                        .collect(Collectors.joining(",")))
                .append("\n"));
    return builder.toString();
  }

  private static String jsonString(String text) {
    var builder = new StringBuilder("\"");
    for (var index = 0; index < text.length(); index++) {
      var c = text.charAt(index);
      switch (c) {
        case '"' -> builder.append("\\\"");
        case '\\' -> builder.append("\\\\");
        case '\n' -> builder.append("\\n");
        case '\r' -> builder.append("\\r");
        case '\t' -> builder.append("\\t");
        default -> {
          if (c < 0x20) builder.append(String.format("\\u%04x", (int) c));
          else builder.append(c);
        }
      }
    }
    return builder.append("\"").toString();
  }

  /**
   * @return the compact json of value
   */
  public static String json(Object value) {
    if (value == null) return "null";
    if (value instanceof Boolean) return value.toString();
    if (value instanceof Number number) {
      var d = number.doubleValue();
      return Double.isNaN(d) || Double.isInfinite(d)
          ? jsonString(value.toString())
          : value.toString();
    }
    if (value instanceof Map<?, ?> map)
      return map.entrySet().stream()
          .map(e -> jsonString(String.valueOf(e.getKey())) + ":" + json(e.getValue()))
          .collect(Collectors.joining(",", "{", "}"));
    if (value instanceof Collection<?> collection)
      return collection.stream().map(Format::json).collect(Collectors.joining(",", "[", "]"));
    return jsonString(raw(value));
  }

  /**
   * @return the json with indentation
   */
  public static String prettyJson(Object value) {
    return indent(json(value));
  }

  /**
   * @param text which may be a json
   * @return the json with indentation, or empty if the text is not a json object (or array)
   */
  public static Optional<String> tryPretty(String text) {
    if (text == null) return Optional.empty();
    var trimmed = text.trim();
    if (trimmed.length() < 2) return Optional.empty();
    var first = trimmed.charAt(0);
    var last = trimmed.charAt(trimmed.length() - 1);
    if (!((first == '{' && last == '}') || (first == '[' && last == ']'))) return Optional.empty();
    // the cheap check of structure
    var depth = 0;
    var inString = false;
    var escaped = false;
    for (var index = 0; index < trimmed.length(); index++) {
      var c = trimmed.charAt(index);
      if (inString) {
        if (escaped) escaped = false;
        else if (c == '\\') escaped = true;
        else if (c == '"') inString = false;
        continue;
      }
      if (c == '"') inString = true;
      else if (c == '{' || c == '[') depth++;
      else if (c == '}' || c == ']') depth--;
      if (depth < 0) return Optional.empty();
      if (depth == 0 && index != trimmed.length() - 1) return Optional.empty();
    }
    if (depth != 0 || inString) return Optional.empty();
    return Optional.of(indent(trimmed));
  }

  private static String indent(String json) {
    var builder = new StringBuilder();
    var depth = 0;
    var inString = false;
    var escaped = false;
    for (var index = 0; index < json.length(); index++) {
      var c = json.charAt(index);
      if (inString) {
        builder.append(c);
        if (escaped) escaped = false;
        else if (c == '\\') escaped = true;
        else if (c == '"') inString = false;
        continue;
      }
      if (Character.isWhitespace(c)) continue;
      switch (c) {
        case '"' -> {
          inString = true;
          builder.append(c);
        }
        case '{', '[' -> {
          var next = nextNonSpace(json, index + 1);
          if (next < json.length() && (json.charAt(next) == '}' || json.charAt(next) == ']')) {
            // the empty container is kept compact
            builder.append(c).append(json.charAt(next));
            index = next;
          } else {
            depth++;
            builder.append(c).append("\n").append("  ".repeat(depth));
          }
        }
        case '}', ']' -> {
          depth = Math.max(0, depth - 1);
          builder.append("\n").append("  ".repeat(depth)).append(c);
        }
        case ',' -> builder.append(c).append("\n").append("  ".repeat(depth));
        case ':' -> builder.append(": ");
        default -> builder.append(c);
      }
    }
    return builder.toString();
  }

  private static int nextNonSpace(String text, int from) {
    var index = from;
    while (index < text.length() && Character.isWhitespace(text.charAt(index))) index++;
    return index;
  }

  // ---------------------------------[error]---------------------------------//

  /**
   * @return the root error which is not a wrapper of async operation
   */
  public static Throwable unwrap(Throwable error) {
    var current = error;
    while (current.getCause() != null
        && (current instanceof CompletionException
            || current instanceof ExecutionException
            || current.getClass().getSimpleName().equals("ExecutionRuntimeException")))
      current = current.getCause();
    return current;
  }

  /**
   * @return true if the error is caused by the input of users, so the stack trace is useless
   */
  public static boolean expected(Throwable error) {
    var e = unwrap(error);
    return e instanceof IllegalArgumentException && e.getMessage() != null;
  }

  /**
   * @return the message which is readable to users. The common errors of kafka are explained.
   */
  public static String message(Throwable error) {
    var e = unwrap(error);
    var detail = e.getMessage() == null || e.getMessage().isBlank() ? "" : e.getMessage().trim();
    var suffix = detail.isEmpty() ? "" : " (" + detail + ")";
    return switch (e.getClass().getSimpleName()) {
      case "NotConnectedException" -> detail;
      case "TimeoutException" ->
          "The cluster did not answer in time. Check the address and the network, then retry."
              + suffix;
      case "UnknownHostException" -> "The host can't be resolved: " + detail;
      case "ConnectException", "DisconnectException", "NetworkException" ->
          "Can't reach the cluster. Check the address, the port and the firewall." + suffix;
      case "UnknownTopicOrPartitionException" ->
          "The topic or the partition does not exist. It may be deleted, so please refresh."
              + suffix;
      case "TopicExistsException" -> "The topic already exists." + suffix;
      case "InvalidReplicationFactorException" ->
          "The number of replicas is larger than the number of available brokers." + suffix;
      case "InvalidPartitionsException" ->
          "The number of partitions is invalid. It can be increased only." + suffix;
      case "GroupNotEmptyException" ->
          "The group still has active members. Stop the consumers before deleting it." + suffix;
      case "TopicAuthorizationException",
          "GroupAuthorizationException",
          "ClusterAuthorizationException",
          "TransactionalIdAuthorizationException",
          "DelegationTokenAuthorizationException" ->
          "Permission denied. The account has no ACL for this operation." + suffix;
      case "SaslAuthenticationException", "SslAuthenticationException" ->
          "Authentication failed. Check the credentials." + suffix;
      case "UnsupportedVersionException" ->
          "The cluster does not support this request. It may be too old." + suffix;
      case "InvalidConfigurationException", "ConfigException", "InvalidRequestException" ->
          "The value is rejected by the cluster." + suffix;
      case "PolicyViolationException" ->
          "The request is rejected by the policy of cluster." + suffix;
      case "NumberFormatException" -> "Please type a number." + suffix;
      case "NoSuchElementException" ->
          "The target is not found. Please refresh and retry." + suffix;
      default -> {
        if (e instanceof IllegalArgumentException && !detail.isEmpty()) yield detail;
        yield detail.isEmpty()
            ? e.getClass().getSimpleName()
            : e.getClass().getSimpleName() + ": " + detail;
      }
    };
  }

  public static String stackTrace(Throwable error) {
    var writer = new StringWriter();
    error.printStackTrace(new PrintWriter(writer));
    return writer.toString();
  }

  private Format() {}
}
