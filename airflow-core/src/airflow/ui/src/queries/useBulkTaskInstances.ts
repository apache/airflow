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
  type BulkTaskInstancesMutationResult,
  useGetDagRunsKey,
  useBulkTaskInstances as useBulkTaskInstancesMutation,
  useGetTaskInstancesKey,
} from "openapi/queries";
import type { BulkBodyBulkTaskInstanceBody } from "openapi/requests/types.gen";

import { toaster } from "src/system-components";

import { tiPerAttemptQueryKeys } from "./gridViewQueryKeys";

type Props = {
  readonly deselectKeys: (keys: Array<string>) => void;
  readonly onSuccessConfirm: VoidFunction;
};

export const useBulkTaskInstances = ({ deselectKeys, onSuccessConfirm }: Props) => {
  const queryClient = useQueryClient();
  const { t: translate } = useTranslation(["common", "dags"]);

  const onSuccess = async (response: BulkTaskInstancesMutationResult) => {
    const responseData = response.data;

    await Promise.all([
      queryClient.invalidateQueries({ queryKey: [useGetTaskInstancesKey] }),
      queryClient.invalidateQueries({ queryKey: [useGetDagRunsKey] }),
      ...tiPerAttemptQueryKeys.map((key) => queryClient.invalidateQueries({ queryKey: key })),
    ]);

    const isDelete = Boolean(responseData?.delete);
    const actionResult = responseData?.delete ?? responseData?.update;
    const toasterKey = isDelete ? "toaster.bulkDelete" : "toaster.bulkUpdate";

    if (!actionResult) {
      return;
    }

    const successKeys = actionResult.success ?? [];
    const actionErrors = actionResult.errors ?? [];

    if (successKeys.length > 0) {
      toaster.create({
        description: translate(`${toasterKey}.success.description`, {
          count: successKeys.length,
          keys: successKeys.join(", "),
          resourceName: translate("taskInstance_other"),
        }),
        title: translate(`${toasterKey}.success.title`, {
          resourceName: translate("taskInstance_other"),
        }),
        type: "success",
      });
      deselectKeys(successKeys);
    }

    // Per-entity failures (status 200 with items in ``errors``) keep the dialog open
    // so the user can see what failed; the consumer renders ``data.<action>.errors``.
    if (actionErrors.length === 0) {
      onSuccessConfirm();
    }
  };

  const { data, error, isPending, mutate, reset } = useBulkTaskInstancesMutation(undefined, { onSuccess });

  const bulkAction = (requestBody: BulkBodyBulkTaskInstanceBody) => {
    reset();
    mutate({ body: requestBody, path: { dag_id: "~", dag_run_id: "~" } });
  };

  return { bulkAction, data: data?.data, error, isPending, reset };
};
