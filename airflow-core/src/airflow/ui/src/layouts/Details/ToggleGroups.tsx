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
import type { ButtonGroupProps } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import { ExpandCollapseButtons } from "src/components/ExpandCollapseButtons";

import { useGroups } from "src/context/groups";

export const ToggleGroups = (props: ButtonGroupProps) => {
  const { t: translate } = useTranslation();
  const { allGroupIds: groupIds, mappedTaskIds, openGroupIds, setOpenGroupIds } = useGroups();
  // Mapped tasks expand and collapse along with the groups.
  const allGroupIds = [...groupIds, ...mappedTaskIds];

  // Don't show button if the Dag has no task groups or mapped tasks
  if (!allGroupIds.length) {
    return undefined;
  }

  const isExpandDisabled = allGroupIds.every((id) => openGroupIds.includes(id));
  const isCollapseDisabled = !openGroupIds.length;

  const onExpand = () => {
    setOpenGroupIds(allGroupIds);
  };

  const onCollapse = () => {
    setOpenGroupIds([]);
  };

  const expandLabel = translate("dag:taskGroups.expandAll");
  const collapseLabel = translate("dag:taskGroups.collapseAll");

  return (
    <ExpandCollapseButtons
      collapseLabel={collapseLabel}
      expandLabel={expandLabel}
      isCollapseDisabled={isCollapseDisabled}
      isExpandDisabled={isExpandDisabled}
      onCollapse={onCollapse}
      onExpand={onExpand}
      {...props}
    />
  );
};
