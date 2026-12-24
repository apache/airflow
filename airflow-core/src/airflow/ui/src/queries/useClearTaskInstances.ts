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
import { useQueryClient } from "@tanstack/react-query";
import { useTranslation } from "react-i18next";

import {
  useGetExecutionKey,
  useGetMappedTaskInstanceKey,
  UseGetDagRunKeyFn,
  useGetDagRunsKey,
  useGetTaskInstancesKey,
  usePostClearTaskInstances,
} from "openapi/queries";
import type { Options } from "openapi/requests/sdk.gen";
import type { PostClearTaskInstancesData } from "openapi/requests/types.gen";

import { toaster } from "src/system-components";

import { getApiErrorDetail, getErrorMessage, getErrorStatus } from "src/utils";

import { dagListQueryKeys, ganttQueryKey, gridQueryKeys, tiPerAttemptQueryKeys } from "./gridViewQueryKeys";
import { useClearTaskInstancesDryRunKey } from "./useClearTaskInstancesDryRun";
import { usePatchTaskInstanceDryRunKey } from "./usePatchTaskInstanceDryRun";

export const useClearTaskInstances = ({
  dagRunId,
  onSuccessConfirm,
}: {
  dagRunId: string;
  onSuccessConfirm: () => void;
}) => {
  const queryClient = useQueryClient();
  const { t: translate } = useTranslation("dags");

  const onError = (error: unknown) => {
    const status = getErrorStatus(error);

    // Skip 403 errors as they are handled by MutationCache
    if (status === 403) {
      return;
    }

    let description: string;

    if (typeof error === "object" && error !== null) {
      description = getErrorMessage(error) ?? "";
      const rawDetail = getApiErrorDetail(error);
      const detail = typeof rawDetail === "string" ? rawDetail : "";

      if (detail.includes("AirflowClearRunningTaskException")) {
        description = detail;
      }
    } else {
      description = translate("common:error.defaultMessage");
    }

    toaster.create({
      description,
      title: translate("dags:runAndTaskActions.clear.error", {
        type: translate("common:taskInstance_one"),
      }),
      type: "error",
    });
  };

  const onSuccess = async (_: unknown, variables: Options<PostClearTaskInstancesData, true>) => {
    const dagId = variables.path.dag_id;
    const runId = variables.body.dag_run_id ?? dagRunId;

    const queryKeys = [
      [useGetExecutionKey, { path: { dag_id: dagId, dag_run_id: runId } }],
      [useGetMappedTaskInstanceKey, { path: { dag_id: dagId, dag_run_id: runId } }],
      UseGetDagRunKeyFn({ path: { dag_id: dagId, dag_run_id: runId } }),
      [useGetDagRunsKey],
      [useGetTaskInstancesKey],
      [useClearTaskInstancesDryRunKey, dagId],
      [usePatchTaskInstanceDryRunKey, dagId, runId],
      ganttQueryKey(dagId, runId),
      ...tiPerAttemptQueryKeys,
      ...dagListQueryKeys,
    ];

    await Promise.all([
      ...gridQueryKeys(dagId).map((key) => queryClient.invalidateQueries({ queryKey: key })),
      ...queryKeys.map((key) => queryClient.invalidateQueries({ queryKey: key })),
    ]);

    onSuccessConfirm();
  };

  return usePostClearTaskInstances(undefined, {
    onError,
    onSuccess,
    // This function uses the mutation function of React
    // For showing the error toast immediately, set retry to 0
    retry: 0,
  });
};
