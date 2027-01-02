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
import { useCallback, useEffect, useMemo } from "react";

import { useSearchParams, useLocation } from "react-router-dom";
import { useLocalStorage } from "usehooks-ts";

import { tableSortKey } from "src/constants/localStorage";
import { SearchParamsKeys } from "src/constants/searchParams";
import { useConfig } from "src/queries/useConfig";

import { searchParamsToState, stateToSearchParams } from "./searchParams";
import type { TableState } from "./types";

type UseTableURLStateOptions = {
  readonly disallowedSortIds?: ReadonlyArray<string>;
};

const stripLeadingSign = (sort: string) => (sort.startsWith("-") ? sort.slice(1) : sort);

export const useTableURLState = (defaultState?: Partial<TableState>, options?: UseTableURLStateOptions) => {
  const [searchParams, setSearchParams] = useSearchParams();
  const location = useLocation();
  const pageName = location.pathname;

  const [sorting, setSorting] = useLocalStorage<TableState["sorting"]>(tableSortKey(pageName), []);

  const pageSize = useConfig("fallback_page_limit") as number;

  const disallowedKey = options?.disallowedSortIds?.join("\0") ?? "";
  const disallowedSortIds = useMemo(
    () => new Set(disallowedKey === "" ? [] : disallowedKey.split("\0")),
    [disallowedKey],
  );

  const filterSorting = useCallback(
    (items: TableState["sorting"]) =>
      disallowedSortIds.size === 0 ? items : items.filter(({ id }) => !disallowedSortIds.has(id)),
    [disallowedSortIds],
  );

  const sanitizedStoredSorting = useMemo(() => filterSorting(sorting), [filterSorting, sorting]);

  const defaultTableState = {
    pagination: {
      pageIndex: 0,
      pageSize,
    },
    sorting: sanitizedStoredSorting,
  } as const satisfies TableState;

  const handleStateChange = (state: TableState) => {
    const nextState = {
      ...state,
      sorting: filterSorting(state.sorting),
    };

    setSearchParams(stateToSearchParams(nextState, defaultTableState), {
      replace: true,
    });
    setSorting(nextState.sorting);
  };

  const rawTableURLState = searchParamsToState(searchParams, {
    ...defaultTableState,
    ...defaultState,
  });

  const tableURLState = {
    ...rawTableURLState,
    sorting: filterSorting(rawTableURLState.sorting),
  };

  useEffect(() => {
    if (disallowedSortIds.size === 0) {
      return;
    }

    if (sanitizedStoredSorting.length !== sorting.length) {
      setSorting(sanitizedStoredSorting);
    }

    const urlSorts = searchParams.getAll(SearchParamsKeys.SORT);
    const validUrlSorts = urlSorts.filter((sort) => !disallowedSortIds.has(stripLeadingSign(sort)));

    if (validUrlSorts.length !== urlSorts.length) {
      const nextParams = new URLSearchParams(searchParams);

      nextParams.delete(SearchParamsKeys.SORT);
      validUrlSorts.forEach((sort) => nextParams.append(SearchParamsKeys.SORT, sort));
      setSearchParams(nextParams, { replace: true });
    }
  }, [disallowedSortIds, sanitizedStoredSorting, searchParams, setSearchParams, setSorting, sorting.length]);

  return {
    setTableURLState: handleStateChange,
    tableURLState,
  };
};
