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
import { advancedSearchKey } from "src/constants/localStorage";
import { SearchParamsKeys } from "src/constants/searchParams";
import { useUrlOrStoredState } from "src/hooks/useUrlOrStoredState";
import { useDefaultMatchAnywhere } from "src/hooks/useUserSettings";

// The "match anywhere" (substring) toggle is mirrored in the URL so a filtered search can be shared
// and reproduced in both directions. ``advanced_search`` is a repeated param carrying each searchbar's
// explicit choice by key: ``key`` for on, ``-key`` for off
// (`?advanced_search=dag_id&advanced_search=-run_id`), keeping each searchbar independent. Resolution
// order: an explicit URL entry wins, so a shared link reproduces the sender's on/off choices whatever
// the recipient's own preferences; otherwise the user's per-searchbar localStorage choice; otherwise
// the global "match anywhere by default" setting. Toggling writes the explicit on/off entry and
// localStorage. Toggling also goes back to the first page, since the current one may not exist in the
// new results; pass ``resetPagination: false`` for a search that does not filter the page's table.
export const useAdvancedSearch = (key: string, { resetPagination = true } = {}) => {
  const [defaultEnabled] = useDefaultMatchAnywhere();
  const [enabled, onToggle] = useUrlOrStoredState<boolean>({
    defaultValue: defaultEnabled,
    readParams: (params) => {
      const urlValues = params.getAll(SearchParamsKeys.ADVANCED_SEARCH);

      return urlValues.includes(key) || (!urlValues.includes(`-${key}`) && undefined);
    },
    storageKey: advancedSearchKey(key),
    writeParams: (params, nextEnabled) => {
      const retained = params
        .getAll(SearchParamsKeys.ADVANCED_SEARCH)
        .filter((value) => value !== key && value !== `-${key}`);

      params.delete(SearchParamsKeys.ADVANCED_SEARCH);
      retained.forEach((value) => params.append(SearchParamsKeys.ADVANCED_SEARCH, value));
      params.append(SearchParamsKeys.ADVANCED_SEARCH, nextEnabled ? key : `-${key}`);
      if (resetPagination) {
        // Kept at 0 rather than dropped: the table reads ``limit`` only alongside ``offset``.
        if (params.has(SearchParamsKeys.OFFSET)) {
          params.set(SearchParamsKeys.OFFSET, "0");
        }
        params.delete(SearchParamsKeys.CURSOR);
      }
    },
  });

  return { enabled, onToggle };
};

// Whether an arg built by ``useAdvancedSearchArg`` searches by prefix (the toggle is off and the search
// has a value), for tables to explain an empty result.
export const isPrefixSearch = (arg: Partial<Record<string, string>>) =>
  Object.keys(arg).some((key) => key.endsWith("PrefixPattern"));

type AdvancedSearchArgOptions<TPrefix extends string, TPattern extends string> = {
  patternApiKey: TPattern;
  prefixApiKey: TPrefix;
  storageKey: string;
  value: string | null | undefined;
};

// Build the right API arg object for a search field that supports both prefix
// (`*_prefix_pattern`) and full-substring (`*_pattern`) variants. The toggle
// state is read from localStorage via ``useAdvancedSearch``, so the pill in the
// FilterBar and the page query stay in sync.
export const useAdvancedSearchArg = <TPrefix extends string, TPattern extends string>({
  patternApiKey,
  prefixApiKey,
  storageKey,
  value,
}: AdvancedSearchArgOptions<TPrefix, TPattern>): Partial<Record<TPattern | TPrefix, string>> => {
  const { enabled } = useAdvancedSearch(storageKey);

  if (value === null || value === undefined || value === "") {
    return {};
  }

  return { [enabled ? patternApiKey : prefixApiKey]: value } as Partial<Record<TPattern | TPrefix, string>>;
};
