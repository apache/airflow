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
import { Box } from "@chakra-ui/react";
import type { ColumnDef } from "@tanstack/react-table";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";

import { useConfigServiceGetConfig } from "openapi/queries";
import type { ConfigOption } from "openapi/requests/types.gen";

import { DataTable } from "src/components/DataTable";
import type { DataTableFeatures } from "src/components/DataTable/features";
import { ErrorAlert } from "src/components/ErrorAlert";

import { useDocumentTitle } from "src/utils";

type ConfigColums = {
  section: string;
} & ConfigOption;

const createColumns = (translate: TFunction): Array<ColumnDef<DataTableFeatures, ConfigColums>> => [
  {
    accessorKey: "section",
    enableSorting: false,
    header: translate("config.columns.section"),
  },
  {
    accessorKey: "key",
    enableSorting: false,
    header: translate("columns.key"),
  },
  {
    accessorKey: "value",
    enableSorting: false,
    header: translate("columns.value"),
  },
  {
    accessorKey: "source",
    enableSorting: false,
    header: translate("config.columns.source"),
  },
];

export const Configs = () => {
  const { t: translate } = useTranslation(["admin", "common"]);

  useDocumentTitle(translate("common:admin.Config"));

  const { data, error } = useConfigServiceGetConfig({ displaySource: true });

  const columns = createColumns(translate);

  const render =
    data?.sections.flatMap((section) =>
      section.options.map((option) => ({
        ...option,
        section: section.name,
      })),
    ) ?? [];

  return (
    <Box px={2}>
      <DataTable
        columns={columns}
        data={render}
        errorMessage={<ErrorAlert error={error} />}
        modelName="admin:config.config"
        total={render.length}
      />
    </Box>
  );
};
