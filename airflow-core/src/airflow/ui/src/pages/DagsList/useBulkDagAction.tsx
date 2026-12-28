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

import { Code } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import { DagService } from "openapi/requests/services.gen";
import type { DAGWithLatestDagRunsResponse } from "openapi/requests/types.gen";

import { ActionErrors } from "src/components/ActionErrors";

import { useBulkSetDagSchedulingState } from "src/queries/useBulkSetDagSchedulingState";

import { getRowKey } from "./dagsListRowKey";

type Props = {
  readonly deselectKeys: (keys: Array<string>) => void;
  readonly selectedDags: Array<DAGWithLatestDagRunsResponse>;
  readonly visibleIds: Set<string>;
};

type Action = "pause" | "unpause";

type Confirmation = {
  action: Action;
  error?: unknown;
  key: string;
  refreshed?: Map<string, DAGWithLatestDagRunsResponse>;
};

export const useBulkDagAction = ({ deselectKeys, selectedDags, visibleIds }: Props) => {
  const { t: translate } = useTranslation("dag");
  const [confirmation, setConfirmation] = useState<Confirmation>();
  const onClose = () => setConfirmation(undefined);
  const { bulkAction, data, error, isPending, reset } = useBulkSetDagSchedulingState({
    deselectKeys,
    onSuccessConfirm: onClose,
  });
  const ids = selectedDags.map(getRowKey);
  const selectionKey = JSON.stringify([...ids].sort((left, right) => left.localeCompare(right)));

  if (confirmation && confirmation.key !== selectionKey) {
    onClose();
  }

  const prepare = async (action: Action) => {
    reset();
    const request = { action, key: selectionKey };

    setConfirmation(request);
    const refreshed = new Map(selectedDags.map((dag) => [dag.dag_id, dag]));
    const remaining = ids.filter((id) => !visibleIds.has(id));

    try {
      // Off-page rows no longer refresh with the list. Keep the repeated dag_ids query parameters bounded.
      while (remaining.length > 0) {
        const dagIds = remaining.slice(0, 20);
        // eslint-disable-next-line no-await-in-loop
        const { dags } = await DagService.getDagsUi({
          dagIds,
          dagRunsLimit: 0,
          excludeStale: false,
          limit: dagIds.length,
        });

        dags.forEach((dag) => refreshed.set(dag.dag_id, dag));
        const returned = new Set(dags.map(getRowKey));

        if (!dagIds.some((id) => returned.has(id))) {
          throw new Error(translate("notFound.message", { dagId: dagIds[0] }));
        }
        remaining.splice(0, dagIds.length, ...dagIds.filter((id) => !returned.has(id)));
      }
      setConfirmation((current) => (current === request ? { ...request, refreshed } : current));
    } catch (error_) {
      setConfirmation((current) => (current === request ? { ...request, error: error_ } : current));
    }
  };

  const targets = selectedDags.map((dag) =>
    visibleIds.has(dag.dag_id) ? dag : (confirmation?.refreshed?.get(dag.dag_id) ?? dag),
  );
  const details = (
    <>
      <Code display="block" maxH="10rem" overflowY="auto" whiteSpace="pre-wrap">
        {ids.join("\n")}
      </Code>
      <ActionErrors actionResponse={data?.update} error={error} />
    </>
  );

  return {
    bulkAction,
    details,
    isPending: isPending || (confirmation !== undefined && !confirmation.refreshed && !confirmation.error),
    loadError: confirmation?.error,
    onClose,
    onOpen: (action: Action) => void prepare(action),
    open: confirmation?.refreshed ? confirmation.action : undefined,
    selectedDags: targets,
    selectionKey,
  };
};

export type BulkDagActionProps = ReturnType<typeof useBulkDagAction>;
