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

  public static MapFn<String, java.util.Map.Entry<String, Long>> entry() {
    return name -> java.util.Map.entry(name, 1L);
  }

  public static MapFn<String, java.util.Optional<String>> optional() {
    return java.util.Optional::of;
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

  /** A sub-interface that fixes MapFn's element type. */
  public interface RowFn extends MapFn<Row, String> {}

  /** Takes the element class through a sub-interface of MapFn. */
  public static final class RowNameViaInterface implements RowFn {
    @Override
    public String apply(Row row) {
      return row.name + "/" + row.size;
    }
  }

  /** A generic base class that leaves MapFn's element type to its subclass. */
  public abstract static class Labeler<T> implements MapFn<T, String> {}

  /** Takes the element class through a generic base class. */
  public static final class RowNameViaBase extends Labeler<Row> {
    @Override
    public String apply(Row row) {
      return row.name + "|" + row.size;
    }
  }

  /** Leaves MapFn's element type a variable, bounded by Row. */
  public static final class Label<T extends Row> implements MapFn<T, String> {
    @Override
    public String apply(T row) {
      return row.name + "#" + row.size;
    }
  }

  /** A generic base class whose element is a list of its type variable. */
  public abstract static class Lister<T> implements MapFn<java.util.List<T>, String> {}

  /** Fixes the base's variable, so the element is a List<Row>. */
  public static final class FirstName extends Lister<Row> {
    @Override
    public String apply(java.util.List<Row> rows) {
      return rows.get(0).name;
    }
  }

  /** Leaves the base's variable unfixed and unbounded, so the element's class is unknown. */
  public static final class AnyLister<T> extends Lister<T> {
    @Override
    public String apply(java.util.List<T> items) {
      return items.toString();
    }
  }

  /** Leaves MapFn's element a bare variable with no bound. */
  public static final class Ident<T> implements MapFn<T, T> {
    @Override
    public T apply(T value) {
      return value;
    }
  }

  /** Bounds its element by a parameterized type, which decodes in full. */
  public static final class ListBound<T extends java.util.List<Row>> implements MapFn<T, String> {
    @Override
    public String apply(T rows) {
      return rows.get(0).name + "*";
    }
  }

  /** Bounds its element by a variable that is bounded in turn. */
  public static final class Chained<U extends Row, T extends U> implements MapFn<T, String> {
    @Override
    public String apply(T row) {
      return row.name + "~";
    }
  }

  /** Bounds its element by a type that leads back to it, which says nothing of its class. */
  public static final class SelfBound<T extends Comparable<T>> implements MapFn<T, String> {
    @Override
    public String apply(T value) {
      return value.toString();
    }
  }

  /** An enclosing class whose variable an inner class's element takes. */
  public static class Outer<T> {
    public class Inner implements MapFn<T, String> {
      @Override
      public String apply(T value) {
        return String.valueOf(value);
      }
    }
  }

  /** Fixes the enclosing class's variable, which an inner class of it finds through its owner type. */
  public static final class OuterRow extends Outer<Row> {
    public class RowInner extends Outer<Row>.Inner {
      @Override
      public String apply(Row row) {
        return row.name + "^";
      }
    }
  }

  /** Implements MapFn raw, so nothing says what its element is, which then decodes untyped. */
  @SuppressWarnings("rawtypes")
  public static final class RawFn implements MapFn {
    @Override
    public Object apply(Object value) {
      return value instanceof java.util.Map ? "a map" : value.getClass().getSimpleName();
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
