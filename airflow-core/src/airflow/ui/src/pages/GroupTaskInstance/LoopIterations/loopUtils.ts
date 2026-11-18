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
import type { LoopSummaryResponse } from "openapi/requests/types.gen";

/** One sentence saying how the loop ended, for the group header and the iterations table. */
export const reasonSentence = (
  translate: (key: string, options?: Record<string, unknown>) => string,
  summary: LoopSummaryResponse,
): string => {
  const options = {
    index: summary.stopped_at_iteration ?? summary.failed_at_iteration,
    max: summary.max_iterations,
    ran: summary.iterations_ran,
    taskId: summary.reason_task_id,
  };

  const statusSentence = translate(`loop.reason.${summary.status}`, options);

  if (summary.reason === null || summary.reason === undefined) {
    return statusSentence;
  }

  switch (summary.reason) {
    case "cap_reached":
      return translate("loop.reason.cap_reached", options);
    case "iteration_failed":
      return translate("loop.reason.iteration_failed", options);
    default:
      return statusSentence;
  }
};
