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

// Query arguments shared by the Dashboard's widgets and its route loader, so the prefetched keys stay the
// ones the widgets request. Kept out of the page modules so the loader doesn't pull them into the main chunk.

export const DASHBOARD_DEFAULT_HOURS = 24;

/**
 * The Dashboard's initial range: the last DASHBOARD_DEFAULT_HOURS hours, ending at the next full minute. The
 * loader and the Dashboard compute the same range, and so the same keys, unless a minute boundary falls
 * between them.
 */
export const getDashboardRange = () => {
  const end = dayjs().startOf("minute").add(1, "minute");

  return {
    endDate: end.toISOString(),
    startDate: end.subtract(DASHBOARD_DEFAULT_HOURS, "hour").toISOString(),
  };
};

export const DASHBOARD_ASSET_EVENTS_DEFAULT_ORDER = "-timestamp";

export const getDashboardAssetEventsParams = ({
  endDate,
  orderBy = DASHBOARD_ASSET_EVENTS_DEFAULT_ORDER,
  startDate,
}: {
  endDate: string;
  orderBy?: string;
  startDate: string;
}) => ({
  query: {
    limit: 6,
    order_by: [orderBy],
    timestamp_gte: startDate,
    timestamp_lte: endDate,
  },
});

export const FAVORITE_DAGS_LIMIT = 10;

export const FAVORITE_DAGS_PARAMS = { query: { is_favorite: true, limit: FAVORITE_DAGS_LIMIT } };

export const getDagImportErrorsSummaryParams = ({
  bundleName,
  folder,
}: { bundleName?: string; folder?: string } = {}) => ({
  query: {
    bundle_name: bundleName,
    filename_folder: folder,
    limit: 1,
  },
});
