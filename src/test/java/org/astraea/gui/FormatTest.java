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

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import org.astraea.common.DataSize;
import org.astraea.common.MapUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class FormatTest {

  @Test
  void testText() {
    Assertions.assertEquals("", Format.text("size", null));
    Assertions.assertEquals("123", Format.text("lag", 123));
    Assertions.assertEquals("1,234,567", Format.text("lag", 1234567L));
    // the identifier has no separator
    Assertions.assertEquals("1234567", Format.text("producer id", 1234567L));
    Assertions.assertEquals("19092", Format.text("port", 19092));
    Assertions.assertEquals("12345", Format.text("broker:12345", 12345));
    Assertions.assertEquals("1.50", Format.text("rate", 1.5D));
    Assertions.assertEquals("12,345.7", Format.text("rate", 12345.67D));
    Assertions.assertEquals("0.0012", Format.text("rate", 0.0012D));
    Assertions.assertEquals("20,000", Format.text("rate", 20000D));
    Assertions.assertEquals(
        "2026-12-25 03:04:05", Format.text("time", LocalDateTime.of(2026, 12, 25, 3, 4, 5)));
    Assertions.assertEquals("true", Format.text("internal", true));
    Assertions.assertEquals("abc", Format.text("topic", "abc"));
  }

  @Test
  void testCompare() {
    // the size is compared by bytes instead of text
    Assertions.assertTrue(Format.compare(DataSize.MB.of(10), DataSize.GB.of(9)) < 0);
    Assertions.assertTrue(Format.compare(9, 10L) < 0);
    Assertions.assertTrue(Format.compare(10.5D, 10) > 0);
    Assertions.assertTrue(Format.compare("9", "10") < 0);
    Assertions.assertTrue(Format.compare("12.5%", "100.0%") < 0);
    Assertions.assertTrue(Format.compare("abc", "ABD") < 0);
    Assertions.assertEquals(0, Format.compare("abc", "abc"));
    Assertions.assertTrue(
        Format.compare(LocalDateTime.of(2026, 1, 1, 0, 0), LocalDateTime.of(2026, 1, 2, 0, 0)) < 0);
    Assertions.assertTrue(Format.compare(false, true) < 0);
    // the empty value is the last
    Assertions.assertTrue(Format.compare("", 1) > 0);
    Assertions.assertTrue(Format.compare(1, "") < 0);
    Assertions.assertTrue(Format.compare(null, "a") > 0);
    Assertions.assertEquals(0, Format.compare("", null));

    var values = new ArrayList<Object>(List.of(DataSize.GB.of(1), "", DataSize.KB.of(5)));
    values.sort(Format::compare);
    Assertions.assertEquals(DataSize.KB.of(5), values.get(0));
    Assertions.assertEquals("", values.get(2));
  }

  @Test
  void testRelative() {
    var now = LocalDateTime.of(2026, 12, 25, 12, 0, 0);
    Assertions.assertEquals("just now", Format.relative(now.minusSeconds(2), now));
    Assertions.assertEquals("30 seconds ago", Format.relative(now.minusSeconds(30), now));
    Assertions.assertEquals("1 minute ago", Format.relative(now.minusSeconds(61), now));
    Assertions.assertEquals("3 hours ago", Format.relative(now.minusHours(3), now));
    Assertions.assertEquals("2 days ago", Format.relative(now.minusDays(2), now));
    Assertions.assertEquals("in 5 minutes", Format.relative(now.plusMinutes(5), now));
  }

  @Test
  void testTone() {
    Assertions.assertEquals("true", Format.tone("internal", true));
    Assertions.assertEquals("false", Format.tone("internal", false));
    Assertions.assertEquals("success", Format.tone("state", "Stable"));
    Assertions.assertEquals("success", Format.tone("state", "leader, preferred, in-sync"));
    Assertions.assertEquals("warning", Format.tone("state", "Empty"));
    Assertions.assertEquals("warning", Format.tone("state", "PreparingRebalance"));
    Assertions.assertEquals("warning", Format.tone("state", "CompletingRebalance"));
    Assertions.assertEquals("danger", Format.tone("state", "Dead"));
    Assertions.assertEquals("danger", Format.tone("state", "in-sync, offline"));
    Assertions.assertEquals("success", Format.tone("state", "ok"));
    Assertions.assertEquals("success", Format.tone("role", "voter"));
    // "broker" contains "ok", but it is not a state
    Assertions.assertEquals("", Format.tone("role", "broker"));
    // only the columns of state are colored
    Assertions.assertEquals("", Format.tone("topic", "dead"));
    Assertions.assertEquals("", Format.tone("state", 123));
  }

  @Test
  void testCsv() {
    var row0 = MapUtils.<String, Object>of("topic", "a,b", "note", "say \"hi\"");
    var row1 = new LinkedHashMap<String, Object>();
    row1.put("topic", "c");
    row1.put("size", DataSize.MB.of(3));
    row1.put("lines", "1\n2");
    Assertions.assertEquals(
        List.of("topic", "note", "size", "lines"), Format.keys(List.of(row0, row1)));
    var lines = Format.csv(List.of(row0, row1)).split("\n", -1);
    Assertions.assertEquals("topic,note,size,lines", lines[0]);
    Assertions.assertEquals("\"a,b\",\"say \"\"hi\"\"\",,", lines[1]);
    Assertions.assertEquals("c,," + DataSize.MB.of(3) + ",\"1", lines[2]);
    Assertions.assertEquals("2\"", lines[3]);
  }

  @Test
  void testJson() {
    var row = new LinkedHashMap<String, Object>();
    row.put("topic", "a\"b");
    row.put("partitions", 3);
    row.put("internal", false);
    row.put("tags", List.of("x", "y"));
    row.put("nothing", null);
    Assertions.assertEquals(
        "{\"topic\":\"a\\\"b\",\"partitions\":3,\"internal\":false,\"tags\":[\"x\",\"y\"],\"nothing\":null}",
        Format.json(row));
    Assertions.assertEquals(
        "{\n  \"a\": 1,\n  \"b\": [\n    1,\n    2\n  ],\n  \"c\": {}\n}",
        Format.tryPretty("{\"a\":1, \"b\":[1,2],\"c\":{ }}").get());
    // the separators in string are kept
    Assertions.assertEquals(
        "{\n  \"a\": \"x,y:{z}\"\n}", Format.tryPretty("{\"a\":\"x,y:{z}\"}").get());
    Assertions.assertTrue(Format.tryPretty("hello").isEmpty());
    Assertions.assertTrue(Format.tryPretty("{broken").isEmpty());
    Assertions.assertTrue(Format.tryPretty("{}{}").isEmpty());
    Assertions.assertTrue(Format.tryPretty(null).isEmpty());
    Assertions.assertTrue(Format.prettyJson(Map.of("a", 1)).contains("\"a\": 1"));
  }

  @Test
  void testMessage() {
    Assertions.assertEquals(
        "bad input",
        Format.message(new CompletionException(new IllegalArgumentException("bad input"))));
    Assertions.assertTrue(Format.expected(new IllegalArgumentException("bad input")));
    Assertions.assertFalse(Format.expected(new RuntimeException("boom")));
    Assertions.assertTrue(
        Format.message(new CompletionException(new TimeoutException("10s")))
            .startsWith("The cluster did not answer in time"));
    Assertions.assertEquals("RuntimeException: boom", Format.message(new RuntimeException("boom")));
    Assertions.assertEquals("IllegalStateException", Format.message(new IllegalStateException()));
    Assertions.assertEquals(
        "please connect", Format.message(new NotConnectedException("please connect")));
    Assertions.assertTrue(Format.stackTrace(new RuntimeException("boom")).contains("FormatTest"));
  }
}
