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
import { useEffect } from "react";

import { useLocalStorage } from "usehooks-ts";

import type { Direction } from "src/components/Graph/DirectionDropdown";

import { directionKey, showAllDependenciesKey } from "src/constants/localStorage";
import { useDefaultGraphDirection, useDefaultShowAllDependencies } from "src/hooks/useUserSettings";

/**
 * A graph's own value of an option, falling back to the user's default from the Settings page.
 * A graph's own value is cleared once it matches the default, so a later change to the default applies to it.
 */
const useGraphOption = <T>(key: string, defaultValue: T) => {
  const [storedValue, setStoredValue, removeStoredValue] = useLocalStorage<T | null>(key, null);

  useEffect(() => {
    if (storedValue === defaultValue) {
      removeStoredValue();
    }
  }, [defaultValue, removeStoredValue, storedValue]);

  const setValue = (value: T) => {
    if (value === defaultValue) {
      removeStoredValue();
    } else {
      setStoredValue(value);
    }
  };

  return [storedValue ?? defaultValue, setValue] as const;
};

/** Layout direction of a Dag or asset graph. */
export const useGraphDirection = (graphId: string) => {
  const [defaultDirection] = useDefaultGraphDirection();

  return useGraphOption<Direction>(directionKey(graphId), defaultDirection);
};

/** Whether a Dag's graph shows the asset and Dag dependencies around its tasks. */
export const useShowAllDependencies = (dagId: string) => {
  const [defaultShowAllDependencies] = useDefaultShowAllDependencies();

  return useGraphOption<boolean>(showAllDependenciesKey(dagId), defaultShowAllDependencies);
};
