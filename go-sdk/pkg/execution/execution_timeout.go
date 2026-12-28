// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package execution

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"runtime/debug"
	"time"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// resolveExecutionTimeout reads ti_context.execution_timeout. As in Python, zero means no timeout
// and a negative value has already elapsed. The timeout cancels ctx, the task's context, with
// sdk.TaskTimeout as the cause, and then waits on shutdown, its parent, for the supervisor's SIGTERM.
func resolveExecutionTimeout(
	shutdown context.Context,
	ctx context.Context,
	cancel context.CancelCauseFunc,
	fromContext any,
	logger *slog.Logger,
	client *CoordinatorClient,
) (bundle.ExecutionTimeout, error) {
	if fromContext == nil {
		return bundle.NoExecutionTimeout, nil
	}
	seconds, ok := ifaceFloat(fromContext)
	switch {
	case !ok:
		return nil, fmt.Errorf(
			"ti_context.execution_timeout has unexpected wire shape %T",
			fromContext,
		)
	case seconds == 0:
		return bundle.NoExecutionTimeout, nil
	case seconds < 0:
		return nil, fmt.Errorf(
			"%w: execution_timeout of %g seconds has already elapsed", sdk.TaskTimeout, seconds,
		)
	}
	return enabledExecutionTimeout{
		seconds:  seconds,
		logger:   logger,
		client:   client,
		shutdown: shutdown,
		ctx:      ctx,
		cancel:   cancel,
	}, nil
}

type enabledExecutionTimeout struct {
	seconds  float64
	logger   *slog.Logger
	client   *CoordinatorClient
	shutdown context.Context
	ctx      context.Context
	cancel   context.CancelCauseFunc
}

// Run arms the supervisor, which sends SIGTERM killed_task_cleanup_time after the timeout, and
// does not call fn if the supervisor rejects that. At the timeout it cancels the task's ctx
// with sdk.TaskTimeout, then waits until fn returns or the supervisor's SIGTERM cancels shutdown.
// A panic in fn is raised again in the caller's goroutine.
func (t enabledExecutionTimeout) Run(fn func()) error {
	_, err := t.client.comm.Communicate(
		t.shutdown,
		genmodels.SetExecutionTimeout{TimeoutSeconds: t.seconds},
	)
	if err != nil {
		return fmt.Errorf("applying execution_timeout: %w", err)
	}

	timeoutErr := fmt.Errorf("%w after %g seconds", sdk.TaskTimeout, t.seconds)
	timer := time.AfterFunc(secondsToDuration(t.seconds), func() { t.cancel(timeoutErr) })
	done := make(chan *taskPanic, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				done <- &taskPanic{value: r, stack: debug.Stack()}
				return
			}
			done <- nil
		}()
		fn()
	}()

	select {
	case p := <-done:
		// Stop fails only when the timer has fired, so the task cannot time out after this.
		if timer.Stop() {
			p.raise()
			return nil
		}
		t.logPanicAfterTimeout(p)
	case <-t.ctx.Done():
		if !errors.Is(context.Cause(t.ctx), sdk.TaskTimeout) {
			// A SIGTERM before the timeout: the task's own outcome stands.
			timer.Stop()
			(<-done).raise()
			return nil
		}
		t.logger.Warn("Task reached its execution_timeout; waiting for it to stop",
			"timeout_seconds", t.seconds,
		)
		select {
		case p := <-done:
			t.logPanicAfterTimeout(p)
		case <-t.shutdown.Done():
			// fn is still running after Run returns, until the process exits.
			go func() { t.logPanicAfterTimeout(<-done) }()
		}
	}
	return timeoutErr
}

// logPanicAfterTimeout logs a panic in fn once the task has already timed out, which stays the
// task's outcome.
func (t enabledExecutionTimeout) logPanicAfterTimeout(p *taskPanic) {
	if p != nil {
		t.logger.Error("Task panicked after its execution_timeout",
			"error", p.value,
			"stack", string(p.stack),
		)
	}
}

// taskPanic carries a panic in the task function, with the stack where it happened, out of the
// goroutine that Run calls it in.
type taskPanic struct {
	value any
	stack []byte
}

func (p *taskPanic) raise() {
	if p != nil {
		panic(p)
	}
}

// maxDurationSeconds is the longest timeout time.Duration can hold, about 292 years.
const maxDurationSeconds = float64(math.MaxInt64) / float64(time.Second)

func secondsToDuration(seconds float64) time.Duration {
	if seconds >= maxDurationSeconds {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(seconds * float64(time.Second))
}
