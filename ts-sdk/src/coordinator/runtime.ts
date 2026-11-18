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

// Coordinator runtime entrypoint.
//
// Invoked by Airflow's coordinator subprocess path:
//
//     node my-bundle.mjs --comm=host:port --logs=host:port
//
// where `my-bundle.mjs` is a user-bundled Node script that imports the SDK,
// registers what it provides on a `Bundle` (a `TaskHandler` per Python-owned
// task, a `Dag` per natively declared one), then awaits `bundle.serve()`. Each
// handler runs inside a task scope, which is what `getContext()` and
// `getClient()` read.
//
// Lifecycle:
//   1. Parse --comm / --logs from argv
//   2. Connect both TCP sockets
//   3. Read the first frame from comm:
//        - DagFileParseRequest → respond with DagFileParsingResult, exit
//        - StartupDetails      → run task, respond Succeed or Fail, exit
//
import { resolveArgs, type BoundArgs } from "./arg-binding.js";
import {
  createCoordinatorClient,
  parseFrameError,
  XCOM_RETURN_KEY,
  type CoordinatorClient,
} from "./client.js";
import { CommChannel } from "./comm-channel.js";
import { LogChannel } from "./log-channel.js";
import {
  AIRFLOW_METADATA_FLAG,
  AIRFLOW_METADATA_SENTINEL,
  buildBundleManifest,
} from "./manifest.js";
import {
  asMsgFromSupervisor,
  SUPERVISOR_API_VERSION,
  type RuntimeDagFileParsingResult,
  type RuntimeRetryTask,
  type RuntimeSucceedTask,
  type RuntimeTaskState,
  type StartupDetails,
} from "./protocol.js";
import type { LoopDecisionPayload } from "../generated/supervisor.js";
import { createLoopSource } from "./loop-context.js";
import { getArgNames } from "../sdk/arg-names.js";
import {
  bundleDags,
  bundleDagTaskIds,
  BundleTaskKind,
  getBundleTask,
  type Bundle,
  type BundleTask,
} from "../sdk/bundle.js";
import { finalizeDag, getAllIterationsArgNames, type Dag } from "../sdk/dag.js";
import { SERIALIZATION_VERSION } from "../generated/dag-schema-fields.js";
import { computeRelativeFileloc, serializeDag } from "./serde.js";
import { buildOperatorContext, runOperator } from "./operator-runner.js";
import type { OperatorContext, OperatorOutcome } from "../sdk/operator.js";
import { createExecutionTimeout, executionTimeoutOf } from "./execution-timeout.js";
import {
  runInTaskScope,
  TaskTimeoutError,
  type TaskContext,
  type TaskFunction,
  type TaskScope,
} from "../sdk/task.js";
import type { JsonValue } from "../sdk/client-types.js";
import { errorMessage, errorStack } from "../sdk/error-message.js";

export const ABORT_GRACE_PERIOD_MS = 30_000;
export const COORDINATOR_RESPONSE_TIMEOUT_MS = 30_000;

/** Options for `startCoordinator()`. */
export interface StartCoordinatorOptions {
  /** Comm socket address (host:port). Must be supplied together with `logsAddr`; otherwise parsed from argv. */
  commAddr?: string;
  /** Logs socket address (host:port). Must be supplied together with `commAddr`; otherwise parsed from argv. */
  logsAddr?: string;
  /** Source argv. Defaults to `process.argv`. */
  argv?: readonly string[];
  /** Ends the process after a task times out. Defaults to `process.exit`; tests replace it. */
  exitProcess?: (code: number) => void;
}

interface ParsedArgs {
  commAddr: string;
  logsAddr: string;
}

type SignalListener = NodeJS.SignalsListener;

interface ProcessSignalSource {
  on(signal: NodeJS.Signals, listener: SignalListener): ProcessSignalSource;
  off(signal: NodeJS.Signals, listener: SignalListener): ProcessSignalSource;
}

interface RuntimeAbortOptions {
  signalSource?: ProcessSignalSource;
  exitProcess?: (code: number) => never;
}

export interface RuntimeAbort {
  readonly signal: AbortSignal;
  dispose(): void;
}

const ABORT_SIGNALS: readonly NodeJS.Signals[] = ["SIGTERM", "SIGINT"];
const ABORT_FORCE_EXIT_CODE = 1;

export function parseArgs(argv: readonly string[]): ParsedArgs {
  let commAddr: string | null = null;
  let logsAddr: string | null = null;
  for (const arg of argv) {
    if (arg.startsWith("--comm=")) {
      commAddr = arg.slice("--comm=".length);
    } else if (arg.startsWith("--logs=")) {
      logsAddr = arg.slice("--logs=".length);
    }
  }
  if (!commAddr) throw new Error("Missing --comm=host:port");
  if (!logsAddr) throw new Error("Missing --logs=host:port");
  return { commAddr, logsAddr };
}

/** Start the coordinator runtime, dispatching to `bundle`. Resolves when the
 *  subprocess has delivered its terminal frame and closed both sockets.
 *
 *  Internal: `bundle.serve()` is the entry point Dag authors call, so this is
 *  deliberately absent from the package `"exports"` map. Tests drive it
 *  directly to supply explicit socket addresses. */
export async function startCoordinator(
  bundle: Bundle,
  opts: StartCoordinatorOptions = {},
): Promise<void> {
  const argv = opts.argv ?? process.argv;
  if (argv.includes(AIRFLOW_METADATA_FLAG)) {
    process.stdout.write(
      `${AIRFLOW_METADATA_SENTINEL}${JSON.stringify(buildBundleManifest(bundle))}\n`,
    );
    return;
  }
  const parsed =
    opts.commAddr && opts.logsAddr
      ? { commAddr: opts.commAddr, logsAddr: opts.logsAddr }
      : parseArgs(argv);

  let logs: LogChannel | null = null;
  let comm: CommChannel | null = null;
  let runtimeAbort: RuntimeAbort | null = null;
  let timedOut = false;

  try {
    // Records emitted before the `--logs` socket connects are buffered and
    // flushed on connect; if the connect fails, close() dumps them to stderr.
    // Root logger is `ts-sdk`; subsystems use child names (`ts-sdk.runtime`,
    // `ts-sdk.comm`, `ts-sdk.client`) so structlog's ConsoleRenderer prints
    // them as a distinct `[name]` column on the supervisor side.
    logs = LogChannel.createBuffered();
    const runtimeLogs = logs.child("runtime");
    runtimeLogs.debug("Connecting log socket", { logs_addr: parsed.logsAddr });
    await logs.connect(parsed.logsAddr);
    const byDag = bundleDagTaskIds(bundle);
    runtimeLogs.info("Coordinator runtime started", {
      registered_tasks: Object.fromEntries(byDag),
      count: [...byDag.values()].reduce((total, tasks) => total + tasks.length, 0),
      // Cadwyn schema version this SDK was generated against. Logged
      // for operator visibility; not sent on the wire.
      supervisor_api_version: SUPERVISOR_API_VERSION,
    });

    const connection = await CommChannel.connect(parsed.commAddr, logs.child("comm"));
    comm = connection.channel;
    const firstFrame = connection.firstFrame;
    runtimeLogs.debug("Connected comm socket", { commAddr: parsed.commAddr });
    runtimeAbort = createRuntimeAbort(runtimeLogs);

    const body = asMsgFromSupervisor(firstFrame.body);

    if (body.type === "DagFileParseRequest") {
      runtimeLogs.info("Received Dag parse request", {
        file: body.file,
        bundle_path: body.bundle_path,
      });
      const response = handleParse(body, bundle, runtimeLogs);
      await sendSupervisorResponse(firstFrame.id, response, comm, runtimeLogs);
    } else if (body.type === "StartupDetails") {
      runtimeLogs.info("Received task startup details", {
        dag_id: body.ti.dag_id,
        task_id: body.ti.task_id,
        run_id: body.ti.run_id,
        try_number: body.ti.try_number,
        map_index: body.ti.map_index ?? -1,
        bundle: body.bundle_info.name,
      });
      const outcome = await handleTask(
        body,
        bundle,
        comm,
        runtimeLogs,
        logs.child("client"),
        runtimeAbort.signal,
      );
      const response = outcome.response;
      timedOut = outcome.timedOut;
      await sendSupervisorResponse(firstFrame.id, response, comm, runtimeLogs);
      if (timedOut) {
        runtimeLogs.info("Exiting after the task timed out", { task_id: body.ti.task_id });
      }
      if (response.type === "SucceedTask") {
        runtimeLogs.info("Task succeeded", { task_id: body.ti.task_id });
      } else if (response.type === "DeferTask") {
        runtimeLogs.info("Task deferred", { task_id: body.ti.task_id });
      } else if (response.type === "AwaitInputTask") {
        runtimeLogs.info("Task awaiting input", { task_id: body.ti.task_id });
      }
    } else {
      const errMsg = `First frame must be DagFileParseRequest or StartupDetails, got ${body.type}`;
      runtimeLogs.error("Unexpected first frame", { type: body.type });
      await sendSupervisorResponse(firstFrame.id, null, comm, runtimeLogs, {
        error: "protocol_error",
        detail: errMsg,
      });
    }
  } finally {
    runtimeAbort?.dispose();
    await comm?.close();
    await logs?.close();
  }
  // A task that timed out may have left work running that ignored its signal,
  // which would keep the process alive. Its outcome is already reported, so end
  // the process as it would end once that work finished.
  if (timedOut) (opts.exitProcess ?? process.exit)(0);
}

export function createRuntimeAbort(
  logs: LogChannel | null,
  opts: RuntimeAbortOptions = {},
): RuntimeAbort {
  const controller = new AbortController();
  const signalSource = opts.signalSource ?? process;
  const exitProcess = opts.exitProcess ?? ((code: number): never => process.exit(code));
  let disposed = false;
  let forceExitTimer: ReturnType<typeof setTimeout> | null = null;
  const signalListeners = new Map<NodeJS.Signals, SignalListener>();

  const handleSignal = (signal: NodeJS.Signals): void => {
    if (disposed) return;
    if (controller.signal.aborted) {
      logs?.warning("Additional abort signal received", { signal });
      return;
    }

    logs?.warning("Abort signal received", {
      signal,
      grace_period_ms: ABORT_GRACE_PERIOD_MS,
    });
    controller.abort(new Error(`Task aborted by ${signal}`));
    forceExitTimer = setTimeout(() => {
      logs?.error("Abort grace period expired; forcing process exit", {
        signal,
        grace_period_ms: ABORT_GRACE_PERIOD_MS,
      });
      exitProcess(ABORT_FORCE_EXIT_CODE);
    }, ABORT_GRACE_PERIOD_MS);
  };

  for (const signal of ABORT_SIGNALS) {
    const listener: SignalListener = () => handleSignal(signal);
    signalListeners.set(signal, listener);
    signalSource.on(signal, listener);
  }

  return {
    signal: controller.signal,
    dispose: () => {
      disposed = true;
      for (const [signal, listener] of signalListeners) {
        signalSource.off(signal, listener);
      }
      signalListeners.clear();
      if (forceExitTimer !== null) {
        clearTimeout(forceExitTimer);
        forceExitTimer = null;
      }
    },
  };
}

/**
 * Answer a parse request with the Dags this bundle declared in TypeScript.
 *
 * A Dag known only through task handlers is left out: its graph belongs to the
 * Python Dag file that declares it, and serializing it here would register a
 * second Dag with the same `dag_id` from a different `fileloc`.
 *
 * No handler body runs: a `TaskRef` is inert, so reading a Dag only walks what
 * its module already built. Reading it is also what enforces that every task
 * was called exactly once, which is why a Dag that is not fully laid out
 * surfaces here.
 *
 * A Dag that cannot be finalized or serialized becomes an import error against
 * this file, as a Python Dag file that raises does, rather than failing the
 * whole parse: one broken Dag must not take out the others a bundle serves.
 */
function handleParse(
  request: { file: string; bundle_path: string },
  bundle: Bundle,
  logs: LogChannel,
): RuntimeDagFileParsingResult {
  const fileloc = request.file;
  const relativeFileloc = computeRelativeFileloc(fileloc, request.bundle_path);
  const serializedDags: { data: Record<string, unknown> }[] = [];
  // Airflow keys an import error by the bundle-relative path and holds one row
  // per file (`DagFileProcessorManager.update_import_errors`), so every failure
  // in this bundle is reported under that one key, naming its Dag in the
  // message. An absolute path, or one with a Dag id appended, would give a row
  // the UI cannot tie back to the file, and would leave the file itself looking
  // healthy while its Dags had vanished.
  const failures: string[] = [];

  const dags = [...bundleDags(bundle).values()];
  for (const dag of dags) {
    try {
      finalizeDag(dag);
      serializedDags.push({
        data: {
          __version: SERIALIZATION_VERSION,
          dag: serializeDag(dag, fileloc, relativeFileloc),
        },
      });
    } catch (err) {
      const detail = errorMessage(err);
      logs.error("Dag could not be serialized", { dag_id: dag.dagId, detail });
      failures.push(`Dag "${dag.dagId}": ${detail}`);
    }
  }

  logs.info("Parse-mode response", {
    fileloc,
    dag_ids: dags.map((dag) => dag.dagId),
    serialized: serializedDags.length,
    import_errors: failures.length,
  });
  const result: RuntimeDagFileParsingResult = {
    type: "DagFileParsingResult",
    fileloc,
    serialized_dags: serializedDags,
  };
  if (failures.length > 0) {
    result.import_errors = { [relativeFileloc]: failures.join("\n") };
  }
  return result;
}

async function handleTask(
  details: StartupDetails,
  bundle: Bundle,
  comm: CommChannel,
  logs: LogChannel,
  clientLogs: LogChannel,
  signal: AbortSignal,
): Promise<{ response: OperatorOutcome; timedOut: boolean }> {
  const ti = details.ti;
  // How a task ends as a failure: log the reason, then report the task as failed (or for retry, if
  // it has retries left). Each operator gets this, and the catches below use it for any error
  // reading the Dag or an operator throws.
  const fail = (
    message: string,
    options?: Parameters<OperatorContext["fail"]>[1],
    stack?: string | null,
  ) => {
    const { logEvent = "Task failed", logFields, ...ending } = options ?? {};
    logs.error(logEvent, {
      ...logFields,
      task_id: ti.task_id,
      error: message,
      ...(stack !== undefined && { stack }),
    });
    return buildFailureResponse(details, message, ending);
  };
  let task: BundleTask | undefined;
  try {
    task = getBundleTask(bundle, ti.dag_id, ti.task_id);
  } catch (err) {
    return { response: fail(errorMessage(err), undefined, errorStack(err)), timedOut: false };
  }

  if (!task) {
    logs.warning("No handler registered for task", {
      dag_id: ti.dag_id,
      task_id: ti.task_id,
      available: Object.fromEntries(bundleDagTaskIds(bundle)),
    });
    // A missing handler means this bundle cannot run the task, so retrying the
    // same bundle/configuration mismatch would not help.
    const response: RuntimeTaskState = {
      type: "TaskState",
      state: "removed",
      end_date: new Date().toISOString(),
    };
    return { response, timedOut: false };
  }

  const timeoutSeconds = executionTimeoutOf(details.ti_context);
  const timeout =
    timeoutSeconds === null
      ? null
      : createExecutionTimeout(timeoutSeconds, {
          cleanupMs: ABORT_GRACE_PERIOD_MS,
          stopWaiting: signal,
        });
  // The task sees one signal: aborted by SIGTERM/SIGINT, or at its timeout.
  const ctx = buildContext(
    details,
    timeout ? AbortSignal.any([signal, timeout.signal]) : signal,
    logs,
  );
  const client = createCoordinatorClient(comm, ctx, ti.id, clientLogs);
  const loop = details.ti_context.loop;
  const scope: TaskScope = {
    ctx,
    client,
    ...(loop != null && { loop: createLoopSource(loop, client) }),
  };
  const allIterationsArgs = readsAllIterations(task.dag, ti.task_id);
  // Starts the task's work, its handler call or its operator, and waits for it
  // under its execution_timeout, which counts from here. The order matters: a
  // timeout that has already passed fails before the work starts, and the
  // supervisor's deadline starts right before the work, as the runtime's does.
  const runTimed: RunTimed = async (start) => {
    if (timeout === null) return start();
    if (timeout.seconds < 0) throw new TaskTimeoutError(timeout.seconds);
    await sendTimeoutToSupervisor(comm, logs, timeout.seconds);
    return timeout.wait(start());
  };
  const response =
    task.kind === BundleTaskKind.HANDLER
      ? await runHandler(details, task.fn, scope, client, logs, runTimed, allIterationsArgs)
      : await runOperatorTask(
          details,
          task,
          ctx,
          client,
          logs,
          fail,
          scope,
          runTimed,
          allIterationsArgs,
        );
  return { response, timedOut: timeout?.signal.aborted ?? false };
}

/** Run an operator task under its execution_timeout. */
async function runOperatorTask(
  details: StartupDetails,
  task: Extract<BundleTask, { kind: typeof BundleTaskKind.OPERATOR }>,
  ctx: TaskContext,
  client: CoordinatorClient,
  logs: LogChannel,
  fail: OperatorContext["fail"],
  scope: TaskScope,
  runTimed: RunTimed,
  allIterationsArgs?: ReadonlySet<string>,
): Promise<OperatorOutcome> {
  try {
    return await runTimed(() =>
      runOperator(
        task.operator,
        buildOperatorContext({
          details,
          dag: task.dag,
          ctx,
          client,
          logs,
          fail,
          scope,
          ...(allIterationsArgs && { allIterationsArgs }),
        }),
      ),
    );
  } catch (err) {
    if (err instanceof TaskTimeoutError) {
      logs.error("Task timed out", {
        task_id: ctx.taskId,
        error: err.message,
        stack: err.stack ?? null,
      });
      return buildFailureResponse(details, err.message);
    }
    return fail(errorMessage(err));
  }
}

/**
 * The arguments task `taskId` reads every iteration of a loop task through, as `all()` recorded them
 * in this bundle's Dag. None for a Python Dag's task, whose graph this bundle does not hold.
 */
function readsAllIterations(dag: Dag | undefined, taskId: string): ReadonlySet<string> | undefined {
  return dag === undefined ? undefined : getAllIterationsArgNames(dag, taskId);
}

/** Bind a handler's arguments, or the failure to report when they cannot be bound. */
async function bindArgs(
  details: StartupDetails,
  handler: TaskFunction,
  scope: TaskScope,
  client: CoordinatorClient,
  logs: LogChannel,
  allIterationsArgs?: ReadonlySet<string>,
): Promise<BoundArgs | RuntimeRetryTask | RuntimeTaskState> {
  try {
    return await resolveArgs(details.ti_context?.arg_bindings, {
      client,
      signal: scope.ctx.signal,
      logs,
      argNames: getArgNames(handler),
      ...(allIterationsArgs && { allIterationsArgs }),
    });
  } catch (err) {
    // Before the handler ran, so nothing it might have written is at stake.
    const message = errorMessage(err);
    logs.error("Cannot bind this task's call arguments", {
      task_id: scope.ctx.taskId,
      error: message,
    });
    return buildFailureResponse(details, message);
  }
}

/** Run the author's handler: bind its arguments, call it, push what it returns. */
async function runHandler(
  details: StartupDetails,
  handler: TaskFunction,
  scope: TaskScope,
  client: CoordinatorClient,
  logs: LogChannel,
  runTimed: RunTimed,
  allIterationsArgs?: ReadonlySet<string>,
): Promise<RuntimeSucceedTask | RuntimeRetryTask | RuntimeTaskState> {
  const { ctx } = scope;
  const bound = await bindArgs(details, handler, scope, client, logs, allIterationsArgs);
  if (!("args" in bound)) return bound;
  // Startup-details fields already logged above (`Received task
  // startup details`); this line just marks the handler-call boundary.
  logs.debug("Dispatching to handler", { task_id: ctx.taskId, bound_args: bound.names });

  try {
    // The scope is installed around the call, not awaited inside it: the store
    // follows the handler across every `await` it makes, so `getContext()` and
    // `getClient()` work at any depth without the handler being handed either.
    // A handler that times out never gets here, even if it returns: its result
    // is not pushed, and the task fails with the timeout.
    const result = await runTimed(async () =>
      runInTaskScope(scope, () => handler(bound.args as never)),
    );
    if (result !== undefined) {
      await client.setXCom({ key: XCOM_RETURN_KEY, value: result as JsonValue });
    }
    // SucceedTask MUST include task_outlets and outlet_events as
    // empty lists, since the Execution API's TISuccessStatePayload
    // tagged-union validator rejects null for these fields.
    const response: RuntimeSucceedTask = {
      type: "SucceedTask",
      end_date: new Date().toISOString(),
      task_outlets: [],
      outlet_events: [],
    };
    return response;
  } catch (err) {
    const message = errorMessage(err);
    logs.error(err instanceof TaskTimeoutError ? "Task timed out" : "Task failed", {
      task_id: ctx.taskId,
      error: message,
      stack: errorStack(err),
      // A handler that destructured a bound argument under a name nothing
      // folds to gets no error of its own, so a failing task says what its
      // call actually delivered.
      bound_args: bound.names,
    });
    return buildFailureResponse(details, message);
  }
}

/** Starts a task's own work and waits for it under its execution_timeout, if it has one. */
type RunTimed = <T>(start: () => Promise<T>) => Promise<T>;

/**
 * Tell the supervisor the task's timeout now, so its own deadline counts from the
 * same moment as the runtime's. If the message is rejected or cannot be sent, the
 * supervisor keeps the deadline it set when the runtime started.
 */
async function sendTimeoutToSupervisor(
  comm: CommChannel,
  logs: LogChannel,
  timeoutSeconds: number,
): Promise<void> {
  try {
    const err = parseFrameError(
      await comm.request({ type: "SetExecutionTimeout", timeout_seconds: timeoutSeconds }),
    );
    if (err) {
      logs.warning("Supervisor did not take SetExecutionTimeout", { error: err.code });
    }
  } catch (err) {
    logs.warning("Could not send SetExecutionTimeout", {
      error: (err as Error).message ?? String(err),
    });
  }
}

async function sendSupervisorResponse(
  id: number,
  body: unknown,
  comm: CommChannel,
  logs: LogChannel,
  error?: unknown,
): Promise<void> {
  try {
    await comm.sendResponse(id, body, error, { timeoutMs: COORDINATOR_RESPONSE_TIMEOUT_MS });
  } catch (err) {
    logs.error("Failed to send response to supervisor", {
      response_type: responseType(body),
      error: errorMessage(err),
    });
    throw err;
  }
}

function buildFailureResponse(
  details: StartupDetails,
  message: string,
  {
    retry = true,
    loopDecision,
  }: { readonly retry?: boolean; readonly loopDecision?: LoopDecisionPayload } = {},
): RuntimeRetryTask | RuntimeTaskState {
  const endDate = new Date().toISOString();
  if (retry && details.ti_context.should_retry) {
    return {
      type: "RetryTask",
      end_date: endDate,
      retry_reason: message.slice(0, 500),
    };
  }
  return {
    type: "TaskState",
    state: "failed",
    end_date: endDate,
    ...(loopDecision !== undefined && { loop_decision: loopDecision }),
  };
}

function responseType(body: unknown): string {
  if (body && typeof body === "object" && "type" in body) {
    const type = (body as { type?: unknown }).type;
    if (typeof type === "string") return type;
  }
  return "unknown";
}

function toDate(value: string | null | undefined, logs: LogChannel): Date | null {
  if (!value) return null;
  const date = new Date(value);
  if (!Number.isNaN(date.getTime())) return date;
  logs.warning("Ignoring unparsable date-time in run context", { value });
  return null;
}

function buildContext(details: StartupDetails, signal: AbortSignal, logs: LogChannel): TaskContext {
  const dagRun = details.ti_context.dag_run;
  return {
    dagId: details.ti.dag_id,
    taskId: details.ti.task_id,
    runId: details.ti.run_id,
    tryNumber: details.ti.try_number,
    mapIndex: details.ti.map_index ?? -1,
    dagRun: {
      dagId: dagRun.dag_id,
      runId: dagRun.run_id,
      logicalDate: toDate(dagRun.logical_date, logs),
      dataIntervalStart: toDate(dagRun.data_interval_start, logs),
      dataIntervalEnd: toDate(dagRun.data_interval_end, logs),
      runAfter: new Date(dagRun.run_after),
      runType: dagRun.run_type,
      conf: (dagRun.conf ?? {}) as TaskContext["dagRun"]["conf"],
    },
    signal,
  };
}
