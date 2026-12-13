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
import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState } from "react";
import type { ReactNode } from "react";

import { useQuery } from "@tanstack/react-query";

import { ConfigService } from "openapi/requests/services.gen";

type SensitiveFieldsApi = {
  /** Whether the backend has returned a verdict for this name. */
  readonly isKnown: (name: string) => boolean;
  /** Whether a value typed under this name has to be masked. */
  readonly isSensitive: (name: string) => boolean;
  /** Ask the backend about a field name; call it from an effect. */
  readonly register: (name: string) => void;
};

const SensitiveFieldsContext = createContext<SensitiveFieldsApi | null>(null);

// eslint-disable-next-line react/only-export-components
export const useSensitiveFields = () => useContext(SensitiveFieldsContext);

/**
 * Mask the values of fields the backend considers secret while they are being typed.
 *
 * The rule lives in the secrets masker on the server, so the UI asks for a verdict per field name
 * instead of reimplementing the matching. Names are only known as rows mount, so they are collected
 * and sent in one request. Without a provider the hook returns `null` and nothing is masked.
 */
export const SensitiveFieldsProvider = ({ children }: { readonly children: ReactNode }) => {
  const [names, setNames] = useState<Array<string>>([]);
  const collected = useRef(new Set<string>());
  const timer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);

  useEffect(
    () => () => {
      if (timer.current !== undefined) {
        clearTimeout(timer.current);
      }
    },
    [],
  );

  const register = useCallback((name: string) => {
    if (collected.current.has(name)) {
      return;
    }
    collected.current.add(name);
    // One request per batch of rows instead of one per field.
    timer.current ??= setTimeout(() => {
      timer.current = undefined;
      setNames([...collected.current].sort());
    }, 100);
  }, []);

  const { data } = useQuery({
    enabled: names.length > 0,
    queryFn: () => ConfigService.getSensitiveFieldNames({ requestBody: { names } }),
    queryKey: ["sensitiveFieldNames", names],
    staleTime: Infinity,
  });

  const sensitive = useMemo(() => new Set(data?.names ?? []), [data]);

  const known = useMemo(() => new Set(data === undefined ? [] : names), [data, names]);
  const value = useMemo<SensitiveFieldsApi>(
    () => ({
      isKnown: (name: string) => known.has(name),
      isSensitive: (name: string) => sensitive.has(name),
      register,
    }),
    [known, sensitive, register],
  );

  return <SensitiveFieldsContext.Provider value={value}>{children}</SensitiveFieldsContext.Provider>;
};
