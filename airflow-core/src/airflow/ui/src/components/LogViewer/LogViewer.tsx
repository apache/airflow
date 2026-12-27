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

import { Box, Heading } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import type { TaskInstancesLogResponse } from "openapi/requests/types.gen";

import { Modal } from "src/system-components";

import { TaskLogContent, type TaskLogContentProps } from "src/pages/TaskInstance/Logs/TaskLogContent";
import { TaskLogHeader, type TaskLogHeaderProps } from "src/pages/TaskInstance/Logs/TaskLogHeader";
import { getDownloadText } from "src/pages/TaskInstance/Logs/utils";

import { SHORTCUTS } from "src/context/keyboardShortcuts";
import { useShortcut } from "src/hooks/useShortcut";
import type { useCallbackLogs } from "src/queries/useLogs";

import type { useLogDisplayOptions } from "./useLogDisplayOptions";

type LogViewerProps = {
  readonly display: ReturnType<typeof useLogDisplayOptions>;
  readonly downloadName: string;
  readonly error: unknown;
  readonly fetchedData: TaskInstancesLogResponse | undefined;
  readonly isLoading: boolean;
  readonly parsedData: ReturnType<typeof useCallbackLogs>["parsedData"];
  readonly title: string;
};

// The task log viewer for a log with no try to pick, such as a callback's or a trigger's.
export const LogViewer = ({
  display,
  downloadName,
  error,
  fetchedData,
  isLoading,
  parsedData,
  title,
}: LogViewerProps) => {
  const { t: translate } = useTranslation("dag");
  const {
    logLevelFilters,
    setShowLogLevel,
    setShowSource,
    setShowTimestamp,
    setWrap,
    showLogLevel,
    showSource,
    showTimestamp,
    sourceFilters,
    wrap,
  } = display;
  const [fullscreen, setFullscreen] = useState(false);
  const [expanded, setExpanded] = useState(false);
  const [searchQuery, setSearchQuery] = useState("");
  const [activeSearchIndex, setActiveSearchIndex] = useState(0);

  const getLogString = () =>
    getDownloadText({
      fetchedData,
      logLevelFilters,
      showLogLevel,
      showSource,
      showTimestamp,
      sourceFilters,
      translate,
    })
      .filter((line) => line !== "")
      .join("\n");

  const searchMatchIndices = searchQuery
    ? parsedData.searchableText.flatMap((line, index) =>
        line.toLowerCase().includes(searchQuery.toLowerCase()) ? [index] : [],
      )
    : [];

  const downloadLogs = () => {
    const element = document.createElement("a");

    element.href = URL.createObjectURL(new Blob([getLogString()], { type: "text/plain" }));
    element.download = downloadName;
    document.body.append(element);
    element.click();
    element.remove();
  };

  const toggleWrap = () => setWrap(!wrap);
  const toggleTimestamp = () => setShowTimestamp(!showTimestamp);
  const toggleLogLevel = () => setShowLogLevel(!showLogLevel);
  const toggleSource = () => setShowSource(!showSource);
  const toggleFullscreen = () => setFullscreen(!fullscreen);
  const toggleExpanded = () => setExpanded((act) => !act);

  useShortcut({ ...SHORTCUTS.logs.toggleWrap, callback: toggleWrap });
  useShortcut({ ...SHORTCUTS.logs.toggleFullscreen, callback: toggleFullscreen });
  useShortcut({ ...SHORTCUTS.logs.toggleExpand, callback: toggleExpanded });
  useShortcut({ ...SHORTCUTS.logs.toggleTimestamp, callback: toggleTimestamp });
  useShortcut({ ...SHORTCUTS.logs.toggleLogLevel, callback: toggleLogLevel });
  useShortcut({ ...SHORTCUTS.logs.toggleSource, callback: toggleSource });
  useShortcut({ ...SHORTCUTS.logs.downloadLogs, callback: downloadLogs });

  const logHeaderProps: TaskLogHeaderProps = {
    downloadLogs,
    expanded,
    getLogString,
    onSelectTryNumber: () => undefined,
    search: {
      currentMatchIndex: activeSearchIndex,
      onSearchChange: (query: string) => {
        setSearchQuery(query);
        setActiveSearchIndex(0);
      },
      onSearchNext: () => setActiveSearchIndex((prev) => (prev + 1) % Math.max(searchMatchIndices.length, 1)),
      onSearchPrevious: () =>
        setActiveSearchIndex(
          (prev) => (prev - 1 + searchMatchIndices.length) % Math.max(searchMatchIndices.length, 1),
        ),
      searchQuery,
      totalMatches: searchMatchIndices.length,
    },
    showLogLevel,
    showSource,
    showTimestamp,
    sourceOptions: parsedData.sources,
    toggleExpanded,
    toggleFullscreen,
    toggleLogLevel,
    toggleSource,
    toggleTimestamp,
    toggleWrap,
    wrap,
  };

  const logContentProps: TaskLogContentProps = {
    currentMatchLineIndex: searchMatchIndices[activeSearchIndex],
    error,
    expanded,
    isLoading,
    logError: error,
    parsedLogs: parsedData.parsedLogs ?? [],
    searchMatchIndices: searchQuery ? new Set(searchMatchIndices) : undefined,
    searchQuery: searchQuery || undefined,
    wrap,
  };

  return (
    <>
      <TaskLogHeader {...logHeaderProps} />
      <TaskLogContent {...logContentProps} />
      <Modal
        bodyProps={{ display: "flex", flexDirection: "column" }}
        headerProps={{
          children: (
            <Box display="flex" flexDirection="column" width="100%">
              <Heading mb={2} size="xl">
                {title}
              </Heading>
              <TaskLogHeader {...logHeaderProps} isFullscreen />
            </Box>
          ),
          width: "100%",
        }}
        onOpenChange={() => setFullscreen(false)}
        open={fullscreen}
        scrollBehavior="inside"
        size="full"
      >
        <TaskLogContent {...logContentProps} />
      </Modal>
    </>
  );
};
