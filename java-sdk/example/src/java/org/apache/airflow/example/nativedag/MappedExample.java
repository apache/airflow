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

package org.apache.airflow.example.nativedag;

import static java.lang.System.Logger.Level.INFO;

import java.util.List;
import org.apache.airflow.sdk.*;

// Mapped tasks, annotation-style. "measure_file" runs once for each file "list_files" returns,
// after a map that strips each name, and "summarize" reads every instance's result. A blank name
// skips its instance, so "count_kept" needs a trigger rule that accepts a skipped upstream.
@Airflow.Dag(
    id = "java_native_mapped_example",
    description = "Mapped tasks authored with annotations",
    queue = "java",
    tags = {"example", "java-sdk"})
public class MappedExample {
  private static final System.Logger log = System.getLogger(MappedExample.class.getName());

  @Airflow.Task(id = "list_files")
  public List<String> listFiles() {
    return List.of(" a.csv ", "bb.csv", "", "dddd.csv");
  }

  @Airflow.Mapped
  @Airflow.Task(id = "measure_file")
  public long measureFile(Context context, Client client, String bucket, String path) {
    log.log(
        INFO,
        "Instance {0} of {1}: {2}",
        context.ti.mapIndex,
        context.ti.getExpandedTiCount(),
        path);
    client.setRenderedMapIndex("file:" + path);
    return bucket.length() + path.length();
  }

  @Airflow.Mapped
  @Airflow.Task(id = "skip_blank")
  public String skipBlank(String path) {
    if (path.isEmpty()) {
      throw new AirflowSkipException("blank file name");
    }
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

  @Airflow.Task(id = "count_kept", triggerRule = "none_failed")
  public int countKept(XComSequence<String> kept) {
    return kept.length();
  }

  @Airflow.Deps
  static class Wiring implements MappedExampleDeps {
    void depends() {
      var files = listFiles();
      summarize(measureFile(lit("raw"), expand(files).map(String::strip)));
      countKept(skipBlank(expand(files).map(String::strip)));
    }
  }
}
