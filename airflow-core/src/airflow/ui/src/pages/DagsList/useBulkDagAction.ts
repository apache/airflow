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

import type { DAGWithLatestDagRunsResponse } from "openapi/requests/types.gen";

import { useBulkSetDagSchedulingState } from "src/queries/useBulkSetDagSchedulingState";

import { getRowKey } from "./dagsListRowKey";

export type BulkDagActionProps = {
  readonly deselectKeys: (keys: Array<string>) => void;
  readonly selectedDags: Array<DAGWithLatestDagRunsResponse>;
};

export const useBulkDagAction = ({ deselectKeys, selectedDags }: BulkDagActionProps) => {
  const [openFor, setOpenFor] = useState<string>();
  const onClose = () => setOpenFor(undefined);
  const { reset, ...mutation } = useBulkSetDagSchedulingState({ deselectKeys, onSuccessConfirm: onClose });

  // Remount only the dialog to remove stale actions immediately without resetting the mutation.
  const selectionKey = JSON.stringify(selectedDags.map(getRowKey).sort());

  if (openFor !== undefined && openFor !== selectionKey) {
    onClose();
  }

  const onOpen = () => {
    reset();
    setOpenFor(selectionKey);
  };

  return { ...mutation, onClose, onOpen, open: openFor !== undefined, selectionKey };
};
