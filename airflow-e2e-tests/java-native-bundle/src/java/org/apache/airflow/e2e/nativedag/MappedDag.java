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


package org.apache.airflow.e2e.nativedag;

import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import java.util.List;
import java.util.Map;
import org.apache.airflow.sdk.*;

/**
 * Mapped tasks declared with annotations. {@code list_files} returns four names, one blank, and
 * {@code measure} runs once for each, after a {@code map} that strips them. The others show each
 * form: a record per instance, a dict's items, {@code zip} with a fill value, {@code concat}, a
 * label and the instance count, a skip from a callable and from a method, and a reduce.
 */
@Airflow.Dag(
    id = "java_native_mapped_e2e",
    catchup = false,
    queue = QUEUE,
    tags = {"java-sdk", "native", "e2e"})
public class MappedDag {
  public static class Row {
    public String name;
    public long size;
  }

  @Airflow.Task(id = "list_files")
  public List<String> listFiles() {
    return List.of(" a.csv ", "bb.csv", "", "dddd.csv");
  }

  @Airflow.Task(id = "extras")
  public List<Integer> extras() {
    return List.of(1, 2);
  }

  @Airflow.Task(id = "owners")
  public Map<String, Integer> owners() {
    return Map.of("ana", 3, "bo", 5);
  }

  @Airflow.Task(id = "rows")
  public List<Row> rows() {
    var first = new Row();
    first.name = "x";
    first.size = 7;
    var second = new Row();
    second.name = "y";
    second.size = 9;
    return List.of(first, second);
  }

  /** Labels each instance with its file, and counts how many instances there are. */
  @Airflow.Mapped
  @Airflow.Task(id = "measure")
  public long measure(Context context, Client client, String bucket, String path) {
    client.setRenderedMapIndex("file:" + path);
    return context.ti.getExpandedTiCount() * 100L + bucket.length() + path.length();
  }

  /** Skips the blank file. */
  @Airflow.Mapped
  @Airflow.Task(id = "skip_blank")
  public String skipBlank(String path) {
    if (path.isEmpty()) {
      throw new AirflowSkipException("blank file name");
    }
    return path;
  }

  /** Follows an instance that skipped, so it needs a rule that accepts a skipped upstream. */
  @Airflow.Task(id = "count_kept", triggerRule = "none_failed")
  public int countKept(XComSequence<String> kept) {
    return kept.length();
  }

  @Airflow.Mapped
  @Airflow.Task(id = "describe_row")
  public String describeRow(Row row) {
    return row.name + ":" + row.size;
  }

  @Airflow.Mapped
  @Airflow.Task(id = "owner_age")
  public String ownerAge(Map.Entry<String, Integer> owner) {
    return owner.getKey() + "=" + owner.getValue();
  }

  @Airflow.Mapped
  @Airflow.Task(id = "pair_up")
  public String pairUp(List<Object> both) {
    return both.toString();
  }

  @Airflow.Mapped
  @Airflow.Task(id = "chain")
  public String chain(String path) {
    return path;
  }

  @Airflow.Task(id = "summarize")
  public long summarize(XComSequence<Long> sizes) {
    long total = 0;
    for (Long size : sizes) {
      total += size;
    }
    return total;
  }

  @Airflow.Deps
  static class Wiring implements MappedDagDeps {
    void depends() {
      var files = listFiles();
      var sizes = measure(lit("raw"), expand(files).map(String::strip));
      summarize(sizes);
      countKept(skipBlank(expand(files).map(String::strip)));
      describeRow(expand(rows()));
      ownerAge(expandEntries(owners()));
      pairUp(expand(files).zip(expand(extras())).fillValue(null));
      chain(expand(files).concat(expand(files)));
    }
  }
}
