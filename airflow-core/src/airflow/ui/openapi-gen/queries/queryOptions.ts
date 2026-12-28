// generated with @7nohe/openapi-react-query-codegen@3.2.1 

import { queryOptions } from "@tanstack/react-query";
import { dagStats, getAsset, getAssetAlias, getAssetAliases, getAssetEvents, getAssetPartitions, getAssetQueuedEvents, getAssetStateStore, getAssets, getAssetsUi, getAuthMenus, getBackfill, getBackfillProgress, getCalendar, getCalendarDeadlines, getCallbackLogs, getCliLoginMetadata, getConfig, getConfigValue, getConfigs, getConnection, getConnectionTest, getConnections, getCurrentUserInfo, getDag, getDagAssetQueuedEvent, getDagAssetQueuedEvents, getDagBundle, getDagBundleCount, getDagBundleFiles, getDagBundles, getDagDeadlineAlerts, getDagDetails, getDagFolders, getDagRun, getDagRunStateCountsUi, getDagRunStats, getDagRuns, getDagSource, getDagStats, getDagStructure, getDagTags, getDagTimetableTypesUi, getDagVersion, getDagVersionDiff, getDagVersions, getDags, getDagsUi, getDeadlines, getDependencies, getDurableExecution, getEventLog, getEventLogs, getExecution, getExternalLogUrl, getExtraLinks, getGanttData, getGridRuns, getGridTiSummariesStream, getHealth, getHitlDetail, getHitlDetailTryDetail, getHitlDetails, getImportError, getImportErrors, getJobs, getLatestRunInfo, getLog, getLoopHistory, getLoopSummary, getMappedTaskInstance, getMappedTaskInstanceTries, getMappedTaskInstanceTryDetails, getMappedTaskInstances, getPartitionedDagRuns, getPendingPartitionedDagRun, getPlugins, getPool, getPools, getProvider, getProviders, getRecentTaskInstanceStateCountsUi, getTask, getTaskInstance, getTaskInstanceDependencies, getTaskInstanceDependenciesByMapIndex, getTaskInstanceTries, getTaskInstanceTryDetails, getTaskInstances, getTaskStateStore, getTasks, getTrigger, getTriggerLogs, getTriggers, getUpstreamAssetEvents, getVariable, getVariables, getVersion, getXcomEntries, getXcomEntry, historicalMetrics, hookMetaData, importErrors, listAssetStateStore, listBackfillDagRuns, listBackfills, listDagWarnings, listTaskStateStore, listTeams, login, logout, nextRunAssets, structureData, waitDagRunUntilFinished, type Options } from "../requests/sdk.gen";
import type { DagStatsData, GetAssetAliasData, GetAssetAliasesData, GetAssetData, GetAssetEventsData, GetAssetPartitionsData, GetAssetQueuedEventsData, GetAssetStateStoreData, GetAssetsData, GetAssetsUiData, GetAuthMenusData, GetBackfillData, GetBackfillProgressData, GetCalendarData, GetCalendarDeadlinesData, GetCallbackLogsData, GetCliLoginMetadataData, GetConfigData, GetConfigValueData, GetConfigsData, GetConnectionData, GetConnectionTestData, GetConnectionsData, GetCurrentUserInfoData, GetDagAssetQueuedEventData, GetDagAssetQueuedEventsData, GetDagBundleCountData, GetDagBundleData, GetDagBundleFilesData, GetDagBundlesData, GetDagData, GetDagDeadlineAlertsData, GetDagDetailsData, GetDagFoldersData, GetDagRunData, GetDagRunStateCountsUiData, GetDagRunStatsData, GetDagRunsData, GetDagSourceData, GetDagStatsData, GetDagStructureData, GetDagTagsData, GetDagTimetableTypesUiData, GetDagVersionData, GetDagVersionDiffData, GetDagVersionsData, GetDagsData, GetDagsUiData, GetDeadlinesData, GetDependenciesData, GetDurableExecutionData, GetEventLogData, GetEventLogsData, GetExecutionData, GetExternalLogUrlData, GetExtraLinksData, GetGanttDataData, GetGridRunsData, GetGridTiSummariesStreamData, GetHealthData, GetHitlDetailData, GetHitlDetailTryDetailData, GetHitlDetailsData, GetImportErrorData, GetImportErrorsData, GetJobsData, GetLatestRunInfoData, GetLogData, GetLoopHistoryData, GetLoopSummaryData, GetMappedTaskInstanceData, GetMappedTaskInstanceTriesData, GetMappedTaskInstanceTryDetailsData, GetMappedTaskInstancesData, GetPartitionedDagRunsData, GetPendingPartitionedDagRunData, GetPluginsData, GetPoolData, GetPoolsData, GetProviderData, GetProvidersData, GetRecentTaskInstanceStateCountsUiData, GetTaskData, GetTaskInstanceData, GetTaskInstanceDependenciesByMapIndexData, GetTaskInstanceDependenciesData, GetTaskInstanceTriesData, GetTaskInstanceTryDetailsData, GetTaskInstancesData, GetTaskStateStoreData, GetTasksData, GetTriggerData, GetTriggerLogsData, GetTriggersData, GetUpstreamAssetEventsData, GetVariableData, GetVariablesData, GetVersionData, GetXcomEntriesData, GetXcomEntryData, HistoricalMetricsData, HookMetaDataData, ImportErrorsData, ListAssetStateStoreData, ListBackfillDagRunsData, ListBackfillsData, ListDagWarningsData, ListTaskStateStoreData, ListTeamsData, LoginData, LogoutData, NextRunAssetsData, StructureDataData, WaitDagRunUntilFinishedData } from "../requests/types.gen";
import * as Common from "./common";

/**
 * Get Assets
 *
 * Get assets.
 */
export const getAssetsOptions = (clientOptions: Options<GetAssetsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetAssetsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssets({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Asset Aliases
 *
 * Get asset aliases.
 */
export const getAssetAliasesOptions = (clientOptions: Options<GetAssetAliasesData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetAssetAliasesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetAliases({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Asset Alias
 *
 * Get an asset alias.
 */
export const getAssetAliasOptions = (clientOptions: Options<GetAssetAliasData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetAssetAliasKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetAlias({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Asset Events
 *
 * Get asset events.
 */
export const getAssetEventsOptions = (clientOptions: Options<GetAssetEventsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetAssetEventsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Asset Queued Events
 *
 * Get queued asset events for an asset.
 */
export const getAssetQueuedEventsOptions = (clientOptions: Options<GetAssetQueuedEventsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetAssetQueuedEventsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetQueuedEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Asset
 *
 * Get an asset.
 */
export const getAssetOptions = (clientOptions: Options<GetAssetData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetAssetKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAsset({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Asset Queued Events
 *
 * Get queued asset events for a Dag.
 */
export const getDagAssetQueuedEventsOptions = (clientOptions: Options<GetDagAssetQueuedEventsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagAssetQueuedEventsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagAssetQueuedEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Asset Queued Event
 *
 * Get a queued asset event for a Dag.
 */
export const getDagAssetQueuedEventOptions = (clientOptions: Options<GetDagAssetQueuedEventData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagAssetQueuedEventKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagAssetQueuedEvent({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * List Backfills
 *
 * List backfills.
 *
 * Leave out `dag_id` to list backfills across all Dags the user can read.
 */
export const listBackfillsOptions = (clientOptions: Options<ListBackfillsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseListBackfillsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listBackfills({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Backfill
 */
export const getBackfillOptions = (clientOptions: Options<GetBackfillData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetBackfillKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getBackfill({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * List Backfill Dag Runs
 *
 * List Dag runs associated with a backfill, including skipped slots.
 */
export const listBackfillDagRunsOptions = (clientOptions: Options<ListBackfillDagRunsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseListBackfillDagRunsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listBackfillDagRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Connection
 *
 * Get a connection entry.
 */
export const getConnectionOptions = (clientOptions: Options<GetConnectionData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetConnectionKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConnection({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Connection Test
 *
 * Poll for the status of an enqueued connection test by its token (passed as a header).
 */
export const getConnectionTestOptions = (clientOptions: Options<GetConnectionTestData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetConnectionTestKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConnectionTest({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Connections
 *
 * Get all connection entries.
 */
export const getConnectionsOptions = (clientOptions: Options<GetConnectionsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetConnectionsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConnections({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Run
 */
export const getDagRunOptions = (clientOptions: Options<GetDagRunData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagRunKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagRun({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Runs
 *
 * Get all Dag Runs.
 *
 * This endpoint allows specifying `~` as the dag_id to retrieve Dag Runs for all Dags.
 *
 * Supports two pagination modes:
 *
 * **Offset (default):** use `limit` and `offset` query parameters. Returns `total_entries`.
 *
 * **Cursor:** pass `cursor` (empty string for the first page, then `next_cursor` from the response).
 * When `cursor` is provided, `offset` is ignored and `total_entries` is capped at
 * `total_entries_limit` (a value equal to that limit means at least that many runs match).
 * ``next_cursor`` is ``null`` when there are no more pages; ``previous_cursor`` is ``null``
 * on the first page.
 */
export const getDagRunsOptions = (clientOptions: Options<GetDagRunsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagRunsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Upstream Asset Events
 *
 * If dag run is asset-triggered, return the asset events that triggered it.
 */
export const getUpstreamAssetEventsOptions = (clientOptions: Options<GetUpstreamAssetEventsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetUpstreamAssetEventsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getUpstreamAssetEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Experimental: Wait for a dag run to complete, and return task results if requested.
 *
 * 🚧 This is an experimental endpoint and may change or be removed without notice.Successful response are streamed as newline-delimited JSON (NDJSON). Each line is a JSON object representing the Dag run state.
 */
export const waitDagRunUntilFinishedOptions = (clientOptions: Options<WaitDagRunUntilFinishedData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseWaitDagRunUntilFinishedKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => waitDagRunUntilFinished({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Source
 *
 * Get source code using file token.
 */
export const getDagSourceOptions = (clientOptions: Options<GetDagSourceData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagSourceKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagSource({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Bundles
 *
 * List the Dag bundles Airflow knows about.
 *
 * Reports the version of each bundle Airflow currently holds and when a Dag processor last
 * refreshed it, so whoever deployed the code can tell whether it has been picked up yet.
 *
 * Needs ``AccessView.DAG_BUNDLES``. In a multi-team deployment it is checked against each
 * bundle's team, and bundles of a team the caller cannot see are left out.
 */
export const getDagBundlesOptions = (clientOptions: Options<GetDagBundlesData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagBundlesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagBundles({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Bundle
 *
 * Get a Dag bundle.
 */
export const getDagBundleOptions = (clientOptions: Options<GetDagBundleData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagBundleKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagBundle({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Bundle Files
 *
 * List the files in a Dag bundle, ordered by path.
 *
 * Every file the bundle holds is listed, with counts covering the whole file: the bundle is
 * authorized as a unit, so its contents are not narrowed to the Dags the caller may read. What a
 * file's Dags contain, and the text of its import error, stay behind their own permissions.
 *
 * ``can_read_import_error`` is per caller, unlike the counts: it says whether ``GET /importErrors``
 * would return the file's error to them.
 *
 * ``dag_count`` counts live Dags only. Dag rows are never deleted: a file that fails to import
 * has every Dag in it marked stale, and so does a file dropped from the bundle. A file therefore
 * stays listed on the strength of a live Dag *or* an import error, so a file that has just broken
 * does not vanish from the page someone opened to find out why, while a file deleted long ago
 * drops out instead of lingering forever.
 *
 * Parse times come from the Dags in the file rather than the file itself, which is the only
 * record Airflow keeps: a file whose every Dag was removed keeps no parse time of its own.
 */
export const getDagBundleFilesOptions = (clientOptions: Options<GetDagBundleFilesData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagBundleFilesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagBundleFiles({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Stats
 *
 * Get Dag statistics.
 */
export const getDagStatsOptions = (clientOptions: Options<GetDagStatsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagStatsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagStats({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Config
 */
export const getConfigOptions = (clientOptions: Options<GetConfigData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetConfigKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConfig({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Config Value
 */
export const getConfigValueOptions = (clientOptions: Options<GetConfigValueData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetConfigValueKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConfigValue({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * List Dag Warnings
 *
 * Get a list of Dag warnings.
 *
 * Some warnings are computed for a whole Dag file rather than for a single Dag.
 * Their message is replaced with a placeholder when the file also defines Dags the user cannot read.
 */
export const listDagWarningsOptions = (clientOptions: Options<ListDagWarningsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseListDagWarningsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listDagWarnings({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dags
 *
 * Get all Dags.
 */
export const getDagsOptions = (clientOptions: Options<GetDagsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDags({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag
 *
 * Get basic information about a Dag.
 */
export const getDagOptions = (clientOptions: Options<GetDagData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDag({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Details
 *
 * Get details of Dag.
 */
export const getDagDetailsOptions = (clientOptions: Options<GetDagDetailsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagDetailsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Event Log
 */
export const getEventLogOptions = (clientOptions: Options<GetEventLogData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetEventLogKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getEventLog({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Event Logs
 *
 * Get all Event Logs.
 *
 * Supports two pagination modes:
 *
 * **Offset (default):** use `limit` and `offset` query parameters. Returns `total_entries`.
 *
 * **Cursor:** pass `cursor` (empty string for the first page, then `next_cursor` from the response).
 * When `cursor` is provided, `offset` is ignored and `total_entries` is capped at
 * `total_entries_limit` (a value equal to that limit means at least that many events match).
 * ``next_cursor`` is ``null`` when there are no more pages; ``previous_cursor`` is ``null`` on
 * the first page.
 */
export const getEventLogsOptions = (clientOptions: Options<GetEventLogsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetEventLogsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getEventLogs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Extra Links
 *
 * Get extra links for task instance.
 */
export const getExtraLinksOptions = (clientOptions: Options<GetExtraLinksData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetExtraLinksKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getExtraLinks({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Import Error
 *
 * Get an import error.
 */
export const getImportErrorOptions = (clientOptions: Options<GetImportErrorData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetImportErrorKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getImportError({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Import Errors
 *
 * Get all import errors.
 */
export const getImportErrorsOptions = (clientOptions: Options<GetImportErrorsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetImportErrorsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getImportErrors({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Jobs
 *
 * Get all jobs.
 */
export const getJobsOptions = (clientOptions: Options<GetJobsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetJobsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getJobs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Plugins
 */
export const getPluginsOptions = (clientOptions: Options<GetPluginsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetPluginsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getPlugins({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Import Errors
 */
export const importErrorsOptions = (clientOptions: Options<ImportErrorsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseImportErrorsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => importErrors({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Pool
 *
 * Get a pool.
 */
export const getPoolOptions = (clientOptions: Options<GetPoolData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetPoolKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getPool({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Pools
 *
 * Get all pools entries.
 */
export const getPoolsOptions = (clientOptions: Options<GetPoolsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetPoolsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getPools({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Providers
 *
 * Get providers.
 */
export const getProvidersOptions = (clientOptions: Options<GetProvidersData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetProvidersKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getProviders({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Provider
 *
 * Get detailed information about an installed provider.
 */
export const getProviderOptions = (clientOptions: Options<GetProviderData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetProviderKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getProvider({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * List Asset State Store
 *
 * List all state store entries for an asset.
 */
export const listAssetStateStoreOptions = (clientOptions: Options<ListAssetStateStoreData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseListAssetStateStoreKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listAssetStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Asset State Store
 *
 * Get a single asset state store entry.
 */
export const getAssetStateStoreOptions = (clientOptions: Options<GetAssetStateStoreData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetAssetStateStoreKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * List Task State Store
 *
 * List all task state store entries for a task instance.
 */
export const listTaskStateStoreOptions = (clientOptions: Options<ListTaskStateStoreData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseListTaskStateStoreKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listTaskStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Task State Store
 *
 * Get a single task state store entry.
 */
export const getTaskStateStoreOptions = (clientOptions: Options<GetTaskStateStoreData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTaskStateStoreKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Xcom Entry
 *
 * Get an XCom entry.
 */
export const getXcomEntryOptions = (clientOptions: Options<GetXcomEntryData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetXcomEntryKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getXcomEntry({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Xcom Entries
 *
 * Get all XCom entries.
 *
 * This endpoint allows specifying `~` as the dag_id, dag_run_id, task_id to retrieve XCom entries for all Dags.
 */
export const getXcomEntriesOptions = (clientOptions: Options<GetXcomEntriesData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetXcomEntriesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getXcomEntries({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Task Instance
 *
 * Get task instance.
 */
export const getTaskInstanceOptions = (clientOptions: Options<GetTaskInstanceData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTaskInstanceKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstance({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Mapped Task Instances
 *
 * Get list of mapped task instances.
 */
export const getMappedTaskInstancesOptions = (clientOptions: Options<GetMappedTaskInstancesData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetMappedTaskInstancesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getMappedTaskInstances({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Task Instance Dependencies
 *
 * Get dependencies blocking task from getting scheduled.
 */
export const getTaskInstanceDependenciesByMapIndexOptions = (clientOptions: Options<GetTaskInstanceDependenciesByMapIndexData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTaskInstanceDependenciesByMapIndexKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstanceDependenciesByMapIndex({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Task Instance Dependencies
 *
 * Get dependencies blocking task from getting scheduled.
 */
export const getTaskInstanceDependenciesOptions = (clientOptions: Options<GetTaskInstanceDependenciesData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTaskInstanceDependenciesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstanceDependencies({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Task Instance Tries
 *
 * Get list of task instances history.
 *
 * Tries recorded before the task had regions are not included once it has them.
 */
export const getTaskInstanceTriesOptions = (clientOptions: Options<GetTaskInstanceTriesData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTaskInstanceTriesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstanceTries({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Mapped Task Instance Tries
 *
 * Get list of task instances history for a mapped task instance.
 *
 * Tries recorded before the task had regions are not included once it has them.
 */
export const getMappedTaskInstanceTriesOptions = (clientOptions: Options<GetMappedTaskInstanceTriesData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetMappedTaskInstanceTriesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getMappedTaskInstanceTries({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Mapped Task Instance
 *
 * Get task instance.
 */
export const getMappedTaskInstanceOptions = (clientOptions: Options<GetMappedTaskInstanceData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetMappedTaskInstanceKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getMappedTaskInstance({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Task Instances
 *
 * Get list of task instances.
 *
 * This endpoint allows specifying `~` as the dag_id, dag_run_id
 * to retrieve task instances for all Dags and Dag runs.
 *
 * Supports two pagination modes:
 *
 * **Offset (default):** use `limit` and `offset` query parameters. Returns `total_entries`.
 *
 * **Cursor:** pass `cursor` (empty string for the first page, then `next_cursor` from the response).
 * When `cursor` is provided, `offset` is ignored and `total_entries` is capped at
 * `total_entries_limit` (a value equal to that limit means at least that many task instances
 * match). ``next_cursor`` is ``null`` when there are no more pages; ``previous_cursor`` is
 * ``null`` on the first page.
 */
export const getTaskInstancesOptions = (clientOptions: Options<GetTaskInstancesData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTaskInstancesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstances({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Task Instance Try Details
 *
 * Get task instance details by try number.
 */
export const getTaskInstanceTryDetailsOptions = (clientOptions: Options<GetTaskInstanceTryDetailsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTaskInstanceTryDetailsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstanceTryDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Mapped Task Instance Try Details
 */
export const getMappedTaskInstanceTryDetailsOptions = (clientOptions: Options<GetMappedTaskInstanceTryDetailsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetMappedTaskInstanceTryDetailsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getMappedTaskInstanceTryDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Tasks
 *
 * Get tasks for Dag.
 */
export const getTasksOptions = (clientOptions: Options<GetTasksData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTasksKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTasks({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Task
 *
 * Get simplified representation of a task.
 *
 * Pass ``version_number`` (e.g. a task instance's ``dag_version.version_number``) to get the task
 * as defined in that Dag version. Without it the latest version is used. Returns 404 if that
 * version of the Dag does not exist.
 */
export const getTaskOptions = (clientOptions: Options<GetTaskData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTaskKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTask({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Triggers
 *
 * Get the triggers the caller can see, of every kind, and how each is doing.
 *
 * A trigger is visible to whoever can see what it is used by: the task instance or Dag run of its Dag, or
 * an asset one of its watchers watches.
 */
export const getTriggersOptions = (clientOptions: Options<GetTriggersData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTriggersKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTriggers({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Trigger
 *
 * Get a trigger, who it runs for, and how it is doing.
 */
export const getTriggerOptions = (clientOptions: Options<GetTriggerData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTriggerKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTrigger({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Trigger Logs
 *
 * Get the most recent lines a trigger logged, whatever its kind.
 *
 * For a deferred task's trigger, the trigger part of that task try's log; for a callback's trigger, the
 * callback's log; for an asset watcher, its own log files. Lines come from the triggerer running it now,
 * from remote logging, and from the API server's own log folder, merged in time order. The trigger must be
 * visible to the caller, as in GET /triggers/{trigger_id}, and the logs of the task, callback or Dag that uses
 * it readable.
 *
 * A response has a continuation token while the trigger's triggerer is live. Passed back, it gets only the
 * lines logged since. A deferred task's or callback's token reads them from the triggerer that handed it out
 * alone. An asset watcher's also reads on while its triggerer is late and after it moves to another
 * triggerer: the rest of its lines on the one it left, then those on the one it is on now. An answer with no
 * token means the lines can't be read that way any more, as when a deferred task's or callback's trigger
 * moved to another triggerer: ask again without one. ``has_more``, or the ``Airflow-Has-More`` header of an
 * NDJSON answer, says the read stopped at the most one request reads: ask again with the token at once for
 * the rest.
 *
 * An API server reads a few trigger logs at once; past that it answers 429 at once: ask again shortly, with the
 * same token.
 */
export const getTriggerLogsOptions = (clientOptions: Options<GetTriggerLogsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetTriggerLogsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTriggerLogs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Variable
 *
 * Get a variable entry.
 */
export const getVariableOptions = (clientOptions: Options<GetVariableData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetVariableKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getVariable({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Variables
 *
 * Get all Variables entries.
 */
export const getVariablesOptions = (clientOptions: Options<GetVariablesData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetVariablesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getVariables({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Log
 *
 * Get logs for a specific task instance.
 */
export const getLogOptions = (clientOptions: Options<GetLogData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetLogKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getLog({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get External Log Url
 *
 * Get external log URL for a specific task instance.
 */
export const getExternalLogUrlOptions = (clientOptions: Options<GetExternalLogUrlData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetExternalLogUrlKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getExternalLogUrl({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Tags
 *
 * Get all Dag tags.
 */
export const getDagTagsOptions = (clientOptions: Options<GetDagTagsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagTagsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagTags({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Experimental: Compare what two stored versions of a Dag currently hold.
 *
 * 🚧 This is an experimental endpoint and may change or be removed without notice.
 *
 * Reports observed state — what the two stored versions currently hold — not why a version was created. Version access returns the changed structure with identifying path components masked; the raw values behind those changes, and the paths that name them, are disclosed only to a caller who may also read the Dag's code.
 */
export const getDagVersionDiffOptions = (clientOptions: Options<GetDagVersionDiffData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagVersionDiffKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagVersionDiff({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Version
 *
 * Get one Dag Version.
 */
export const getDagVersionOptions = (clientOptions: Options<GetDagVersionData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagVersionKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagVersion({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Versions
 *
 * Get all Dag Versions.
 *
 * This endpoint allows specifying `~` as the dag_id to retrieve Dag Versions for all Dags.
 */
export const getDagVersionsOptions = (clientOptions: Options<GetDagVersionsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagVersionsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagVersions({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Hitl Detail
 *
 * Get a Human-in-the-loop detail of a specific task instance.
 */
export const getHitlDetailOptions = (clientOptions: Options<GetHitlDetailData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetHitlDetailKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getHitlDetail({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Hitl Detail Try Detail
 *
 * Get a Human-in-the-loop detail of a specific task instance.
 */
export const getHitlDetailTryDetailOptions = (clientOptions: Options<GetHitlDetailTryDetailData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetHitlDetailTryDetailKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getHitlDetailTryDetail({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Hitl Details
 *
 * Get Human-in-the-loop details.
 */
export const getHitlDetailsOptions = (clientOptions: Options<GetHitlDetailsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetHitlDetailsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getHitlDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Health
 */
export const getHealthOptions = (clientOptions: Options<GetHealthData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetHealthKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getHealth({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Version
 *
 * Get version information.
 */
export const getVersionOptions = (clientOptions: Options<GetVersionData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetVersionKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getVersion({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Login
 *
 * Redirect to the login URL depending on the AuthManager configured.
 */
export const loginOptions = (clientOptions: Options<LoginData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseLoginKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => login({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Cli Login Metadata
 *
 * Return the login methods the AuthManager configured offers to command-line clients.
 */
export const getCliLoginMetadataOptions = (clientOptions: Options<GetCliLoginMetadataData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetCliLoginMetadataKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getCliLoginMetadata({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Logout
 *
 * Logout the user.
 */
export const logoutOptions = (clientOptions: Options<LogoutData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseLogoutKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => logout({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Auth Menus
 */
export const getAuthMenusOptions = (clientOptions: Options<GetAuthMenusData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetAuthMenusKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAuthMenus({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Current User Info
 *
 * Convienently get the current authenticated user information.
 */
export const getCurrentUserInfoOptions = (clientOptions: Options<GetCurrentUserInfoData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetCurrentUserInfoKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getCurrentUserInfo({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Assets
 *
 * Get assets. Like the public endpoint, but also supports sorting by group and last asset event timestamp.
 */
export const getAssetsUiOptions = (clientOptions: Options<GetAssetsUiData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetAssetsUiKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Next Run Assets
 */
export const nextRunAssetsOptions = (clientOptions: Options<NextRunAssetsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseNextRunAssetsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => nextRunAssets({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Asset Partitions
 *
 * Return the partition keys of an asset with the status of each.
 */
export const getAssetPartitionsOptions = (clientOptions: Options<GetAssetPartitionsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetAssetPartitionsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetPartitions({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Run Stats
 *
 * Get duration statistics for a DAG based on its historical completed runs.
 */
export const getDagRunStatsOptions = (clientOptions: Options<GetDagRunStatsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagRunStatsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagRunStats({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Execution
 *
 * List a Dag run's live task instances with the region structure that locates them.
 *
 * Supplying ``try_number`` selects the tries with that number instead, including archived
 * ones. Use ``region_id``, ``region_index`` and ``try_number`` for exact links.
 */
export const getExecutionOptions = (clientOptions: Options<GetExecutionData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetExecutionKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getExecution({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Partitioned Dag Runs
 *
 * Return PartitionedDagRuns. Filter by dag_id and/or has_created_dag_run_id.
 */
export const getPartitionedDagRunsOptions = (clientOptions: Options<GetPartitionedDagRunsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetPartitionedDagRunsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getPartitionedDagRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Pending Partitioned Dag Run
 *
 * Return full details for pending PartitionedDagRun.
 */
export const getPendingPartitionedDagRunOptions = (clientOptions: Options<GetPendingPartitionedDagRunData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetPendingPartitionedDagRunKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getPendingPartitionedDagRun({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Configs
 *
 * Get configs for UI.
 */
export const getConfigsOptions = (clientOptions: Options<GetConfigsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetConfigsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConfigs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Hook Meta Data
 *
 * Retrieve information about available connection types (hook classes) and their parameters.
 */
export const hookMetaDataOptions = (clientOptions: Options<HookMetaDataData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseHookMetaDataKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => hookMetaData({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Bundle Count
 *
 * Count the Dag bundles holding a Dag or an import error the caller may read.
 *
 * Readable by anyone who can read Dags, unlike ``GET /dagBundles``, so the UI can tell whether a
 * bundle name is worth showing next to an import error. Stale Dags count, and so do import errors
 * in files that never registered a Dag, which ``GET /importErrors`` shows to holders of
 * ``AccessView.IMPORT_ERRORS_ALL``: a bundle whose files all fail to import is where the name
 * matters most.
 */
export const getDagBundleCountOptions = (clientOptions: Options<GetDagBundleCountData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagBundleCountKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagBundleCount({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dags
 *
 * Get Dags with recent DagRun.
 */
export const getDagsUiOptions = (clientOptions: Options<GetDagsUiData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagsUiKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Timetable Types
 *
 * Get timetable types used by readable Dags.
 */
export const getDagTimetableTypesUiOptions = (clientOptions: Options<GetDagTimetableTypesUiData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagTimetableTypesUiKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagTimetableTypesUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Folders
 *
 * Get the distinct folders the readable Dags and import errors live in, scoped to their bundle.
 *
 * A folder is the directory part of a Dag's ``relative_fileloc`` (relative to its
 * bundle root). Because ``relative_fileloc`` is relative to each bundle, the same
 * path can exist in several bundles, so every folder is paired with its bundle
 * name to keep them apart. Dags located directly at the bundle root are
 * represented by an empty ``folder`` string so root-only bundles appear
 * alongside multi-folder bundles and bundle roots stay distinguishable. The
 * result powers the folder navigation tree in the UI, which reconstructs the
 * hierarchy by splitting each path on ``/`` and groups it under its bundle
 * when more than one bundle is present.
 *
 * Stale Dags are left out to match the Dag list, which hides them by default: keeping
 * them would surface folders (or whole bundles, once they stop being parsed) that
 * select down to an empty list.
 *
 * Folders of import errors the caller may read through ``GET /importErrors`` are included
 * too, so a folder whose files all fail to parse can still be selected to see its errors.
 */
export const getDagFoldersOptions = (clientOptions: Options<GetDagFoldersData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagFoldersKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagFolders({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Latest Run Info
 *
 * Get latest run.
 */
export const getLatestRunInfoOptions = (clientOptions: Options<GetLatestRunInfoData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetLatestRunInfoKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getLatestRunInfo({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Run State Counts
 *
 * Return per-Dag DagRun state counts (zero-filled) for the Dag list page.
 */
export const getDagRunStateCountsUiOptions = (clientOptions: Options<GetDagRunStateCountsUiData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagRunStateCountsUiKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagRunStateCountsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Recent Task Instance State Counts
 *
 * Return recent task-instance state counts for the Dags of the given runs, for the Dag list page.
 *
 * Like the Airflow 2 "Recent Tasks" column, a Dag's counts cover all of its running Dag
 * runs, or its latest run when none is running.
 *
 * The Dag list response already carries the latest run of each Dag, so the caller passes
 * those run ids straight in. Deriving the latest run again here would mean an
 * ``ORDER BY run_after DESC LIMIT 1`` per Dag, which has no supporting index and degrades
 * badly once a Dag has many runs. Runs the caller may not read are dropped.
 */
export const getRecentTaskInstanceStateCountsUiOptions = (clientOptions: Options<GetRecentTaskInstanceStateCountsUiData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetRecentTaskInstanceStateCountsUiKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getRecentTaskInstanceStateCountsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dependencies
 *
 * Dependencies graph.
 */
export const getDependenciesOptions = (clientOptions: Options<GetDependenciesData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDependenciesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDependencies({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Historical Metrics
 *
 * Return cluster activity historical metrics.
 */
export const historicalMetricsOptions = (clientOptions: Options<HistoricalMetricsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseHistoricalMetricsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => historicalMetrics({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Dag Stats
 *
 * Return basic Dag stats with counts of Dags in various states.
 */
export const dagStatsOptions = (clientOptions: Options<DagStatsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseDagStatsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => dagStats({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Deadlines
 *
 * Get deadlines for a Dag run.
 *
 * This endpoint allows specifying `~` as the dag_id and dag_run_id to retrieve Deadlines for all
 * Dags and Dag runs.
 */
export const getDeadlinesOptions = (clientOptions: Options<GetDeadlinesData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDeadlinesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDeadlines({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Deadline Alerts
 *
 * Get deadline alerts defined on a Dag, optionally filtered by name pattern.
 */
export const getDagDeadlineAlertsOptions = (clientOptions: Options<GetDagDeadlineAlertsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagDeadlineAlertsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagDeadlineAlerts({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Callback Logs
 *
 * Get the execution logs of a deadline callback.
 */
export const getCallbackLogsOptions = (clientOptions: Options<GetCallbackLogsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetCallbackLogsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getCallbackLogs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Durable Execution
 *
 * Get the durable execution history of a task instance; empty when the task is not durable.
 */
export const getDurableExecutionOptions = (clientOptions: Options<GetDurableExecutionData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDurableExecutionKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDurableExecution({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Structure Data
 *
 * Get Structure Data.
 */
export const structureDataOptions = (clientOptions: Options<StructureDataData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseStructureDataKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => structureData({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Backfill Progress
 *
 * Return Dag run progress counts for a backfill, excluding skipped slots.
 */
export const getBackfillProgressOptions = (clientOptions: Options<GetBackfillProgressData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetBackfillProgressKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getBackfillProgress({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Dag Structure
 *
 * Return dag structure for grid view.
 */
export const getDagStructureOptions = (clientOptions: Options<GetDagStructureData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetDagStructureKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagStructure({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Grid Runs
 *
 * Get info about a run for the grid.
 */
export const getGridRunsOptions = (clientOptions: Options<GetGridRunsData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetGridRunsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getGridRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Grid Ti Summaries Stream
 *
 * Stream TI summaries for multiple Dag runs as NDJSON (one JSON line per run).
 *
 * Each line is a serialized ``GridTISummaries`` object emitted as soon as that
 * run's task instances have been processed, so the client can render columns
 * progressively without waiting for all runs to complete.
 *
 * The serialized Dag structure is served from the app-wide ``DBDagBag`` cache
 * (keyed by ``dag_version_id``), which avoids repeated deserialization across
 * runs of the same version *and* across requests.
 */
export const getGridTiSummariesStreamOptions = (clientOptions: Options<GetGridTiSummariesStreamData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetGridTiSummariesStreamKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getGridTiSummariesStream({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Loop Summary
 *
 * Summarize one loop invocation from the run's live task instances.
 */
export const getLoopSummaryOptions = (clientOptions: Options<GetLoopSummaryData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetLoopSummaryKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getLoopSummary({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Loop History
 *
 * Show loop invocations from recent runs, oldest first.
 */
export const getLoopHistoryOptions = (clientOptions: Options<GetLoopHistoryData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetLoopHistoryKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getLoopHistory({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Gantt Data
 *
 * Get all task instance tries for Gantt chart.
 */
export const getGanttDataOptions = (clientOptions: Options<GetGanttDataData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetGanttDataKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getGanttData({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Calendar
 *
 * Get calendar data for a Dag including historical and planned Dag runs.
 */
export const getCalendarOptions = (clientOptions: Options<GetCalendarData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetCalendarKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getCalendar({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * Get Calendar Deadlines
 *
 * Get aggregated deadline counts for a Dag, bucketed by deadline_time and missed status.
 */
export const getCalendarDeadlinesOptions = (clientOptions: Options<GetCalendarDeadlinesData, true>, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseGetCalendarDeadlinesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getCalendarDeadlines({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
/**
 * List Teams
 */
export const listTeamsOptions = (clientOptions: Options<ListTeamsData, true> = {}, queryKey?: Array<unknown>) => queryOptions({ queryKey: Common.UseListTeamsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listTeams({ ...clientOptions, signal, throwOnError: true }).then(response => response.data) });
