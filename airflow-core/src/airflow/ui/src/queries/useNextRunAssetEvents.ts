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
import dayjs from "dayjs";

import { useAssetServiceGetDagAssetQueuedEvents, useAssetServiceNextRunAssets } from "openapi/queries";
import type { NextRunAssetEventResponse } from "openapi/requests/types.gen";

type Props = {
  readonly dagId: string;
  readonly enabled?: boolean;
  readonly timetablePartitioned: boolean | null;
};

/**
 * The assets of a Dag's schedule and which of them have an event queued toward its next run.
 */
export const useNextRunAssetEvents = ({ dagId, enabled = true, timetablePartitioned }: Props) => {
  const { data: nextRun, isLoading: isNextRunLoading } = useAssetServiceNextRunAssets({ dagId }, undefined, {
    enabled,
  });
  const { data: queuedEventsData, isLoading: isQueuedEventsLoading } = useAssetServiceGetDagAssetQueuedEvents(
    { dagId },
    undefined,
    { enabled: enabled && !timetablePartitioned },
  );

  const nextRunEvents: Array<NextRunAssetEventResponse> = nextRun?.events ?? [];
  const queuedAssetEvents = new Map<number, string>();

  if (!timetablePartitioned) {
    for (const event of queuedEventsData?.queued_events ?? []) {
      // Keep a single event timestamp per asset, using the latest one when duplicates exist.
      const existingEventDate = queuedAssetEvents.get(event.asset_id);

      if (existingEventDate === undefined || dayjs(event.created_at).isAfter(existingEventDate)) {
        queuedAssetEvents.set(event.asset_id, event.created_at);
      }
    }
  }

  // Assets whose event toward the next run has arrived.
  const pendingEvents = nextRunEvents.flatMap((event) => {
    if (timetablePartitioned) {
      return event.last_update === null ? [] : [event];
    }

    const queuedAt = queuedAssetEvents.get(event.id);

    return queuedAt === undefined ? [] : [{ ...event, last_update: event.last_update ?? queuedAt }];
  });

  return {
    isLoading: isNextRunLoading || (!timetablePartitioned && isQueuedEventsLoading),
    nextRun,
    nextRunEvents,
    pendingEvents,
  };
};
