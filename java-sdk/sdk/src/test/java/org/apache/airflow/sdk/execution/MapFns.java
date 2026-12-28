/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.airflow.sdk.execution;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.airflow.sdk.AirflowSkipException;
import org.apache.airflow.sdk.MapFn;

/** The callables a Java author writes, which Kotlin cannot compile into serializable lambdas. */
public final class MapFns {
  private MapFns() {}

  public static MapFn<String, String> methodReference() {
    return String::strip;
  }

  public static MapFn<String, String> lambda() {
    return s -> s.trim();
  }

  public static MapFn<String, String> capturing(String prefix) {
    return s -> prefix + s;
  }

  /** Counts how often a callable ran, since each runs once per instance. */
  public static final AtomicInteger CALLS = new AtomicInteger();

  public static MapFn<String, Integer> length() {
    return s -> {
      CALLS.incrementAndGet();
      return s.length();
    };
  }

  public static MapFn<java.util.List<Object>, String> joined() {
    return parts -> parts.toString();
  }

  public static MapFn<Integer, Integer> twice() {
    return i -> i * 2;
  }

  public static MapFn<Integer, String> describe() {
    return i -> "n=" + i;
  }

  public static MapFn<String, String> skipEmpty() {
    return s -> {
      if (s.isEmpty()) {
        throw new AirflowSkipException("empty");
      }
      return s;
    };
  }

  public static MapFn<String, String> checkedFailure() {
    return s -> {
      throw new IOException("disk gone");
    };
  }

  public static MapFn<Integer, Integer> uncheckedFailure() {
    return i -> {
      throw new IllegalStateException("bad " + i);
    };
  }

  /** A POJO with public fields, which Jackson fills without a constructor. */
  public static final class Row {
    public String name;
    public long size;
  }

  public static MapFn<Row, String> rowName() {
    return row -> row.name + ":" + row.size;
  }

  /** What a record is to Jackson: built through its constructor, so a missing key is an error. */
  public static final class Scored {
    public final String name;
    public final long points;

    @JsonCreator
    public Scored(@JsonProperty("name") String name, @JsonProperty("points") long points) {
      this.name = name;
      this.points = points;
    }
  }

  public static MapFn<Scored, String> scoredName() {
    return scored -> scored.name + "=" + scored.points;
  }

  /** A named class takes the element class from its MapFn supertype. */
  public static final class Describe implements MapFn<Integer, String> {
    @Override
    public String apply(Integer value) {
      return "int " + value;
    }
  }

  /** A named class has no lambda behind it, so it is named by its class. */
  public static final class Upper implements MapFn<String, String> {
    @Override
    public String apply(String value) {
      return value.toUpperCase();
    }
  }
}
