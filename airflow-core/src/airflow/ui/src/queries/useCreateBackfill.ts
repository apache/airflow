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
import { useState } from "react";

import { useQueryClient } from "@tanstack/react-query";
import { useTranslation } from "react-i18next";

import {
  type CreateBackfillMutationResult,
  UseGetDagDetailsKeyFn,
  UseGetDagKeyFn,
  useCreateBackfill as useCreateBackfillMutation,
  useListBackfillsKey,
} from "openapi/queries";
import type { Options } from "openapi/requests/sdk.gen";
import type { CreateBackfillData } from "openapi/requests/types.gen";

import { toaster } from "src/system-components";

import { dagListQueryKeys } from "src/queries/gridViewQueryKeys";

export const useCreateBackfill = ({ onSuccessConfirm }: { onSuccessConfirm: () => void }) => {
  const [dateValidationError, setDateValidationError] = useState<unknown>(undefined);
  const queryClient = useQueryClient();
  const { t: translate } = useTranslation("components");

  const onSuccess = async (
    response: CreateBackfillMutationResult,
    variables: Options<CreateBackfillData, true>,
  ) => {
    const dagId = response.data?.dag_id ?? variables.body.dag_id;
    const drainKeys = variables.body.drain_dag
      ? [UseGetDagKeyFn({ path: { dag_id: dagId } }), UseGetDagDetailsKeyFn({ path: { dag_id: dagId } })]
      : [];

    await Promise.all(
      [[useListBackfillsKey], ...dagListQueryKeys, ...drainKeys].map((queryKey) =>
        queryClient.invalidateQueries({ queryKey }),
      ),
    );
    toaster.create({
      description: translate("backfill.toaster.success.description"),
      title: translate("backfill.toaster.success.title"),
      type: "success",
    });
    onSuccessConfirm();
  };

  const { error, isPending, mutate, reset: resetError } = useCreateBackfillMutation(undefined, { onSuccess });

  const createBackfill = (data: Pick<CreateBackfillData, "body">) => {
    if (data.body.from_date === "" || data.body.to_date === "") {
      setDateValidationError({
        body: {
          detail: translate("backfill.validation.datesRequired"),
        },
      });

      return;
    }

    const dataIntervalStart = new Date(data.body.from_date);
    const dataIntervalEnd = new Date(data.body.to_date);
    const dagId = data.body.dag_id;

    if (dataIntervalStart > dataIntervalEnd) {
      setDateValidationError({
        body: {
          detail: translate("backfill.validation.startBeforeEnd"),
        },
      });

      return;
    }

    const formattedDataIntervalStart = dataIntervalStart.toISOString();
    const formattedDataIntervalEnd = dataIntervalEnd.toISOString();

    mutate({
      body: {
        dag_id: dagId,
        dag_run_conf: data.body.dag_run_conf,
        drain_dag: data.body.drain_dag,
        from_date: formattedDataIntervalStart,
        max_active_runs: data.body.max_active_runs,
        reprocess_behavior: data.body.reprocess_behavior,
        run_backwards: data.body.run_backwards,
        run_on_latest_version: data.body.run_on_latest_version,
        to_date: formattedDataIntervalEnd,
      },
    });
  };

  return { createBackfill, dateValidationError, error, isPending, resetError };
};
