/*!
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

type HistoricalTaskInstance = {
  dag_version_number?: number | null;
  max_end_date: string | null;
  min_start_date: string | null;
  state: string | null;
  task_id: string;
};

export const calculateAverageTaskDurations = (
  instances: Array<HistoricalTaskInstance>,
  versionNumber: number,
) => {
  const statistics = new Map<string, { count: number; total: number }>();

  for (const instance of instances) {
    if (
      instance.state !== "success" ||
      instance.dag_version_number !== versionNumber ||
      !instance.min_start_date ||
      !instance.max_end_date
    ) {
      continue;
    }

    const start = Date.parse(instance.min_start_date);
    const end = Date.parse(instance.max_end_date);

    const duration = (end - start) / 1000;

    if (!Number.isFinite(duration) || duration < 0) {
      continue;
    }

    const previous = statistics.get(instance.task_id) ?? {
      count: 0,
      total: 0,
    };

    statistics.set(instance.task_id, {
      count: previous.count + 1,
      total: previous.total + duration,
    });
  }

  return new Map(Array.from(statistics, ([taskId, value]) => [taskId, value.total / value.count]));
};
