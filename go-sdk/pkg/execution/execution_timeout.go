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
	"sync/atomic"
	"time"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/retry"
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
		expired:  &atomic.Bool{},
		seconds:  seconds,
		logger:   logger,
		client:   client,
		shutdown: shutdown,
		ctx:      ctx,
		cancel:   cancel,
	}, nil
}

type enabledExecutionTimeout struct {
	// expired is set when the timer fires. The task's context keeps the cause of its first
	// cancellation, so after a stop it cannot tell that the timeout passed.
	expired  *atomic.Bool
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
func (t enabledExecutionTimeout) Run(fn func() bool) error {
	_, err := t.client.comm.Communicate(
		t.shutdown,
		genmodels.SetExecutionTimeout{TimeoutSeconds: t.seconds},
	)
	if err != nil {
		return fmt.Errorf("applying execution_timeout: %w", err)
	}

	timeoutErr := fmt.Errorf("%w after %g seconds", sdk.TaskTimeout, t.seconds)
	timer := time.AfterFunc(secondsToDuration(t.seconds), func() {
		t.expired.Store(true)
		t.cancel(timeoutErr)
	})
	done := make(chan fnOutcome, 1)
	go func() {
		var stands bool
		defer func() {
			if r := recover(); r != nil {
				done <- fnOutcome{panic: &taskPanic{value: r, stack: debug.Stack()}}
				return
			}
			done <- fnOutcome{stands: stands}
		}()
		stands = fn()
	}()

	select {
	case o := <-done:
		return t.settle(o, timer, timeoutErr)
	case <-t.ctx.Done():
		if !errors.Is(context.Cause(t.ctx), sdk.TaskTimeout) {
			// A SIGTERM before the timeout leaves the timeout running, as in Python, whose SIGTERM
			// handler only calls on_kill.
			return t.settle(<-done, timer, timeoutErr)
		}
		t.logger.Warn("Task reached its execution_timeout; waiting for it to stop",
			"timeout_seconds", t.seconds,
		)
		select {
		case o := <-done:
			return t.afterTimeout(o, timeoutErr)
		case <-t.shutdown.Done():
			// A select picks at random between ready cases, so an fn that has returned, maybe with
			// a FailTask error, is taken first.
			select {
			case o := <-done:
				return t.afterTimeout(o, timeoutErr)
			default:
			}
			// fn is still running after Run returns, until the process exits.
			go func() { t.logPanicAfterTimeout((<-done).panic) }()
			return timeoutErr
		}
	}
}

// Expired reports whether the timer has fired.
func (t enabledExecutionTimeout) Expired() bool { return t.expired.Load() }

// fnOutcome is how the function Run calls ended: whether its own outcome stands over a timeout,
// or the panic it raised.
type fnOutcome struct {
	stands bool
	panic  *taskPanic
}

// settle returns the outcome of fn, which has returned: its own, unless the timeout passed first.
func (t enabledExecutionTimeout) settle(o fnOutcome, timer *time.Timer, timeoutErr error) error {
	// Stop fails only when the timer has fired, so the task cannot time out after this.
	if timer.Stop() {
		o.panic.raise()
		return nil
	}
	return t.afterTimeout(o, timeoutErr)
}

// afterTimeout returns the outcome of fn, which returned after its timeout: the timeout, unless
// fn says its own outcome stands or panicked with a FailTask error. Python fails a task that turns
// AirflowTaskTimeout into AirflowFailException.
func (t enabledExecutionTimeout) afterTimeout(o fnOutcome, timeoutErr error) error {
	if o.panic != nil {
		if err, ok := o.panic.value.(error); ok && retry.IsFailTask(err) {
			o.panic.raise()
		}
		t.logPanicAfterTimeout(o.panic)
		return timeoutErr
	}
	if o.stands {
		return nil
	}
	return timeoutErr
}

// logPanicAfterTimeout logs a panic in fn once the task has already timed out, which stays the
// task's outcome.
func (t enabledExecutionTimeout) logPanicAfterTimeout(p *taskPanic) {
	if p != nil {
		t.logger.Error("Task panicked after its execution_timeout",
			"error", fmt.Sprint(p.value),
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
