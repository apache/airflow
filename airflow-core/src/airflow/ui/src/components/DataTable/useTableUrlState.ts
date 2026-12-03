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
import { useSearchParams, useLocation } from "react-router-dom";
import { useLocalStorage } from "usehooks-ts";

import { tableSortKey } from "src/constants/localStorage";
import { useConfig } from "src/queries/useConfig";

import { searchParamsToState, stateToSearchParams } from "./searchParams";
import type { TableState } from "./types";

export const useTableURLState = (defaultState?: Partial<TableState>) => {
  const [searchParams, setSearchParams] = useSearchParams();
  const location = useLocation();
  const pageName = location.pathname;

  const [sorting, setSorting] = useLocalStorage<TableState["sorting"]>(tableSortKey(pageName), []);

  const pageSize = useConfig("fallback_page_limit") as number;
  const maximumPageSize = useConfig("maximum_page_limit") as number | undefined;

  // The backend silently clamps the `limit` parameter to maximum_page_limit.
  // A larger page size would break pagination and hide entries, so the page
  // size must never exceed the maximum the backend can return.
  const effectivePageSize =
    typeof maximumPageSize === "number" && maximumPageSize > 0
      ? Math.min(pageSize, maximumPageSize)
      : pageSize;

  const defaultTableState = {
    pagination: {
      pageIndex: 0,
      pageSize: effectivePageSize,
    },
    sorting,
  } as const satisfies TableState;

  const handleStateChange = (state: TableState) => {
    setSearchParams(stateToSearchParams(state, defaultTableState), {
      replace: true,
    });
    setSorting(state.sorting);
  };

  const parsedState = searchParamsToState(searchParams, {
    ...defaultTableState,
    ...defaultState,
  });

  const tableURLState =
    typeof maximumPageSize === "number" &&
    maximumPageSize > 0 &&
    parsedState.pagination.pageSize > maximumPageSize
      ? { ...parsedState, pagination: { ...parsedState.pagination, pageSize: maximumPageSize } }
      : parsedState;

  return {
    setTableURLState: handleStateChange,
    tableURLState,
  };
};
