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
import type { IterationProgressResponse } from "openapi/requests/types.gen";

import { formatNumber } from "./formatNumber";

/** How many indexed tasks finished, out of the length of the input once it is known: "1,240/3,000" or "1,240". */
export const formatIterationProgress = (
  { failed, skipped, succeeded, total }: IterationProgressResponse,
  locale: string,
) => {
  const done = formatNumber(succeeded + skipped + failed, locale);

  return total === null ? done : `${done}/${formatNumber(total, locale)}`;
};

/**
 * The indexed tasks by state for a SegmentedStateBar, the ones still to run as "none".
 *
 * Empty while the total is unknown: the bar then shows the task's own state rather than a share of a
 * length nobody knows yet.
 */
export const getIterationProgressStates = ({
  failed,
  skipped,
  succeeded,
  total,
}: IterationProgressResponse): Record<string, number> =>
  total === null
    ? {}
    : {
        failed,
        none: Math.max(total - succeeded - skipped - failed, 0),
        skipped,
        success: succeeded,
      };
