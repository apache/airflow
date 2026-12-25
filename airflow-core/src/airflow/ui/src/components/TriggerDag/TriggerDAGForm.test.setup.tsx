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
import { vi } from "vitest";

import type * as OpenapiQueries from "openapi/queries";

export const dagParams = {
  paramsDict: {
    message: {
      description: "Message",
      schema: {
        title: "Message",
        type: "string",
      },
      value: "Hello",
    },
  },
};

vi.mock("react-i18next", () => ({
  useTranslation: () => ({
    i18n: { language: "en" },
    t: (translationKey: string) => translationKey,
  }),
}));

export const useDagParamsMock = vi.fn<(...args: Array<unknown>) => unknown>();

vi.mock("src/queries/useDagParams", () => ({
  useDagParams: (...args: Array<unknown>) => useDagParamsMock(...args),
}));

export const togglePauseMock = vi.fn();

vi.mock("src/queries/useTogglePause", () => ({
  useTogglePause: () => ({
    mutate: togglePauseMock,
  }),
}));

vi.mock("openapi/queries", async (importOriginal) => {
  const actual = await importOriginal<typeof OpenapiQueries>();

  return {
    ...actual,
    useDagRunServiceGetDagRuns: vi.fn(() => ({
      data: {
        dag_runs: [
          {
            conf: { multi_select: ["four"] },
            dag_run_id: "only_four",
            run_after: "2025-01-03T00:00:00Z",
          },
          {
            conf: { first: { enabled: true }, second: { enabled: true } },
            dag_run_id: "run_objects",
            run_after: "2025-01-02T00:00:00Z",
          },
          {
            conf: { message: "From recent" },
            dag_run_id: "run_recent",
            run_after: "2025-01-01T00:00:00Z",
          },
        ],
      },
      isFetchedAfterMount: true,
      isFetching: false,
      isSuccess: true,
    })),
  };
});

vi.mock("../DateTimeInput", () => ({
  DateTimeInput: ({ value = "" }: { readonly value?: string }) => (
    <input aria-label="Logical Date" readOnly value={value} />
  ),
}));

vi.mock("../JsonEditor", () => ({
  JsonEditor: ({
    onBlur,
    onChange,
    value = "",
  }: {
    readonly onBlur?: () => void;
    readonly onChange?: (value: string) => void;
    readonly value?: string;
  }) => (
    <textarea
      aria-label="Configuration JSON"
      onBlur={onBlur}
      onChange={(event) => onChange?.(event.target.value)}
      value={value}
    />
  ),
}));
