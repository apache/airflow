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

import { useCallback, useEffect, useRef, useState } from "react";

import { ApiError, createApi } from "src/api";
import type { TaskRegion } from "src/region";
import { type SessionResponse, isTerminalStatus } from "src/types/feedback";

const POLL_INTERVAL_MS = 3000;

interface UseSessionReturn {
  session: SessionResponse | null;
  error: string | null;
  loading: boolean;
  /** Whether the task is still running (undefined until first API response). */
  taskActive: boolean | undefined;
  sendFeedback: (text: string) => Promise<void>;
  approve: () => Promise<void>;
  reject: () => Promise<void>;
  /** Refetch session on demand. */
  refetch: () => Promise<void>;
}

export function useSession(
  dagId: string,
  runId: string,
  taskId: string,
  mapIndex: number,
  region?: TaskRegion,
): UseSessionReturn {
  const [session, setSession] = useState<SessionResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [taskActive, setTaskActive] = useState<boolean | undefined>(undefined);
  const timerRef = useRef<ReturnType<typeof setInterval> | null>(null);
  const pollRef = useRef<AbortController | null>(null);
  const sessionRef = useRef<SessionResponse | null>(null);
  const apiRef = useRef(createApi(dagId, runId, taskId, mapIndex, region));

  const commitSession = useCallback((next: SessionResponse) => {
    sessionRef.current = next;
    setSession(next);
  }, []);

  const cancelPoll = useCallback(() => {
    pollRef.current?.abort();
    pollRef.current = null;
  }, []);

  const stopPolling = useCallback(() => {
    cancelPoll();
    if (timerRef.current) {
      clearInterval(timerRef.current);
      timerRef.current = null;
    }
  }, [cancelPoll]);

  const fetchSession = useCallback(async () => {
    if (pollRef.current !== null) return;
    const poll = new AbortController();
    pollRef.current = poll;
    let finished = false;
    try {
      const data = await apiRef.current.fetchSession(poll.signal);
      if (poll.signal.aborted) return;
      commitSession(data);
      setError(null);
      setTaskActive(true);
      finished = isTerminalStatus(data);
    } catch (err) {
      if (poll.signal.aborted) return;
      if (err instanceof ApiError) {
        setError(err.message);
        if (err.taskActive !== undefined) {
          setTaskActive(err.taskActive);
          finished = !err.taskActive;
        }
      } else {
        setError(err instanceof Error ? err.message : String(err));
      }
    } finally {
      if (!poll.signal.aborted) {
        pollRef.current = null;
        setLoading(false);
        if (finished) stopPolling();
      }
    }
  }, [commitSession, stopPolling]);

  useEffect(() => {
    void fetchSession();
    timerRef.current = setInterval(() => void fetchSession(), POLL_INTERVAL_MS);
    return stopPolling;
  }, [fetchSession, stopPolling]);

  const sendFeedback = useCallback(
    async (text: string) => {
      const prevSession = sessionRef.current;
      const optimisticSession: SessionResponse | null = prevSession && {
        ...prevSession,
        status: "changes_requested",
        conversation: [
          ...prevSession.conversation,
          {
            role: "human",
            content: text,
            iteration: prevSession.iteration,
          },
        ],
      };
      if (optimisticSession) commitSession(optimisticSession);
      try {
        const data = await apiRef.current.submitFeedback(text);
        cancelPoll();
        const current = sessionRef.current;
        if (!current || (!isTerminalStatus(current) && current.iteration <= data.iteration)) {
          commitSession(data);
        }
        setError(null);
      } catch (err) {
        if (prevSession && sessionRef.current === optimisticSession) commitSession(prevSession);
        setError(err instanceof Error ? err.message : String(err));
        throw err;
      }
    },
    [cancelPoll, commitSession],
  );

  const resolveSession = useCallback(
    async (action: () => Promise<SessionResponse>) => {
      try {
        const data = await action();
        commitSession(data);
        setError(null);
        stopPolling();
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err));
        throw err;
      }
    },
    [commitSession, stopPolling],
  );

  const approve = useCallback(
    () => resolveSession(() => apiRef.current.approve()),
    [resolveSession],
  );

  const reject = useCallback(
    () => resolveSession(() => apiRef.current.reject()),
    [resolveSession],
  );

  return { session, error, loading, taskActive, sendFeedback, approve, reject, refetch: fetchSession };
}
