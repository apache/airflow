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

import { Box, ClipboardRoot, Heading, HStack, Text } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { AiOutlineFileSync } from "react-icons/ai";
import { LuFileWarning } from "react-icons/lu";
import { PiFilePy } from "react-icons/pi";

import { useReparseDagFile, useGetImportErrors } from "openapi/queries";

import {
  Accordion,
  ClipboardIconButton,
  IconButton,
  Modal,
  Pagination,
  toaster,
} from "src/system-components";

import { SearchBar } from "src/components/SearchBar";
import Time from "src/components/Time";

import { useConfig } from "src/queries/useConfig";
import { useHasMultipleDagBundles } from "src/queries/useHasMultipleDagBundles";
import { createErrorToaster } from "src/utils";

type ImportDAGErrorModalProps = {
  readonly bundleName?: string;
  readonly folder?: string;
  readonly onClose: () => void;
  readonly open: boolean;
};

const PAGE_LIMIT = 15;

const ReparseButton = ({
  fileToken,
  onReparsed,
}: {
  readonly fileToken: string;
  readonly onReparsed: () => void;
}) => {
  const { t: translate } = useTranslation(["components", "dag"]);

  const { isPending, mutate } = useReparseDagFile(undefined, {
    onError: (error) => createErrorToaster(error, { titleKey: "dag:parse.toaster.error.title" }, translate),
    onSuccess: () => {
      // Reparse is queued for the DAG processor, so the modal cannot know when
      // it lands; polling starts on the first reparse and stops on close.
      onReparsed();
      toaster.create({
        description: translate("dag:parse.toaster.success.description"),
        title: translate("dag:parse.toaster.success.title"),
        type: "success",
      });
    },
  });

  return (
    <IconButton
      data-testid="reparse-import-error"
      label={translate("components:reparseDag")}
      loading={isPending}
      onClick={() => mutate({ path: { file_token: fileToken } })}
      variant="outline"
    >
      <AiOutlineFileSync />
    </IconButton>
  );
};

export const DagImportErrorsModal = ({ bundleName, folder, onClose, open }: ImportDAGErrorModalProps) => {
  const [page, setPage] = useState(1);
  const [searchQuery, setSearchQuery] = useState("");
  const [pollAfterReparse, setPollAfterReparse] = useState(false);
  const autoRefreshInterval = useConfig("auto_refresh_interval") as number | undefined;
  const hasMultipleBundles = useHasMultipleDagBundles();

  const { data } = useGetImportErrors(
    {
      query: {
        bundle_name: bundleName,
        filename_folder: folder,
        filename_pattern: searchQuery || undefined,
        limit: PAGE_LIMIT,
        offset: PAGE_LIMIT * (page - 1),
      },
    },
    undefined,
    {
      enabled: open,
      // Reparse is a queued request the dag processor picks up on its next
      // cycle, so once a reparse has been issued the modal polls until it is
      // closed. autoRefreshInterval mirrors what the dashboard cards use.
      refetchInterval: pollAfterReparse && autoRefreshInterval !== undefined && autoRefreshInterval * 1000,
    },
  );

  const { t: translate } = useTranslation(["dashboard", "components"]);

  const onOpenChange = () => {
    setSearchQuery("");
    setPage(1);
    setPollAfterReparse(false);
    onClose();
  };

  const handleSearchChange = (value: string) => {
    setSearchQuery(value);
    setPage(1);
  };

  return (
    <Modal
      footerProps={{
        children: (
          <Pagination.Root
            count={data?.total_entries ?? 0}
            onPageChange={(event) => setPage(event.page)}
            padding={4}
            page={page}
            pageSize={PAGE_LIMIT}
          >
            <HStack>
              <Pagination.PrevTrigger />
              <Pagination.Items />
              <Pagination.NextTrigger />
            </HStack>
          </Pagination.Root>
        ),
      }}
      headerProps={{
        children: (
          <>
            <HStack fontSize="xl">
              <LuFileWarning />
              <Heading>
                {translate("importErrors.dagImportError", { count: data?.total_entries ?? 0 })}
              </Heading>
            </HStack>
            <SearchBar
              defaultValue={searchQuery}
              onChange={handleSearchChange}
              placeholder={translate("importErrors.searchByFile")}
            />
          </>
        ),
        display: "flex",
        justifyContent: "space-between",
      }}
      onOpenChange={onOpenChange}
      open={open}
      scrollBehavior="inside"
    >
      <Accordion.Root collapsible multiple size="md" variant="enclosed">
        {(data?.import_errors ?? []).map((importError) => (
          <Accordion.Item key={importError.import_error_id} value={String(importError.import_error_id)}>
            <HStack align="stretch" gap={0} w="100%">
              <Accordion.ItemTrigger cursor="pointer" flex="1">
                <HStack alignItems="center" flexWrap="wrap" gap={2} w="100%">
                  <PiFilePy />
                  {importError.filename}
                  {hasMultipleBundles ? (
                    <Text color="fg.muted" fontSize="sm" fontWeight="normal" ms="auto">
                      {translate("importErrors.bundle")}
                      {": "}
                      {importError.bundle_name}
                    </Text>
                  ) : undefined}
                </HStack>
              </Accordion.ItemTrigger>
              <Box alignItems="center" display="flex" flexShrink={0} gap={1} pr={2}>
                <ReparseButton
                  fileToken={importError.file_token}
                  onReparsed={() => setPollAfterReparse(true)}
                />
                <ClipboardRoot value={importError.stack_trace}>
                  <ClipboardIconButton label={translate("importErrors.copyStackTrace")} variant="outline" />
                </ClipboardRoot>
              </Box>
            </HStack>
            <Accordion.ItemContent>
              <Text color="fg.muted" fontSize="sm" mb={1}>
                {translate("importErrors.timestamp")}
                {": "}
                <Time datetime={importError.timestamp} />
              </Text>
              <Text color="fg.error" fontSize="sm" whiteSpace="pre-wrap">
                <code>{importError.stack_trace}</code>
              </Text>
            </Accordion.ItemContent>
          </Accordion.Item>
        ))}
      </Accordion.Root>
    </Modal>
  );
};
