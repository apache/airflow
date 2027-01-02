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
	"sync"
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
		clock:    &timeoutClock{expiredC: make(chan struct{})},
		seconds:  seconds,
		logger:   logger,
		client:   client,
		shutdown: shutdown,
		ctx:      ctx,
		cancel:   cancel,
	}, nil
}

type enabledExecutionTimeout struct {
	clock    *timeoutClock
	seconds  float64
	logger   *slog.Logger
	client   *CoordinatorClient
	shutdown context.Context
	ctx      context.Context
	cancel   context.CancelCauseFunc
}

// stoppedCleanup is how long after Airflow stopped a task before its timeout the runtime waits, once
// the timeout has passed, for the task's function to return. Then it reports the timeout even if
// the function ignores its context, as the TypeScript runtime does after STOPPED_CLEANUP_MS.
var stoppedCleanup = 25 * time.Second

// Run arms the supervisor, which sends SIGTERM killed_task_cleanup_time after the timeout, and
// does not call fn if the supervisor rejects that. At the timeout it cancels the task's ctx
// with sdk.TaskTimeout, then waits until fn returns or the supervisor's SIGTERM cancels shutdown.
// A panic in fn is raised again in the caller's goroutine.
func (t enabledExecutionTimeout) Run(fn func() (bool, error)) error {
	_, err := t.client.comm.Communicate(
		t.shutdown,
		genmodels.SetExecutionTimeout{TimeoutSeconds: t.seconds},
	)
	if err != nil {
		return fmt.Errorf("applying execution_timeout: %w", err)
	}

	timeoutErr := fmt.Errorf("%w after %g seconds", sdk.TaskTimeout, t.seconds)
	t.clock.start(secondsToDuration(t.seconds), func() { t.cancel(timeoutErr) })
	done := make(chan fnOutcome, 1)
	go func() {
		var o fnOutcome
		defer func() {
			if r := recover(); r != nil {
				done <- fnOutcome{panic: &taskPanic{value: r, stack: debug.Stack()}}
				return
			}
			done <- o
		}()
		o.stands, o.err = fn()
	}()

	select {
	case o := <-done:
		return t.settle(o, timeoutErr)
	case <-t.ctx.Done():
		if !errors.Is(context.Cause(t.ctx), sdk.TaskTimeout) {
			return t.afterStop(done, timeoutErr)
		}
		t.logger.Warn("Task reached its execution_timeout; waiting for it to stop",
			"timeout_seconds", t.seconds,
		)
		select {
		case o := <-done:
			return t.afterTimeout(o, timeoutErr)
		case <-t.shutdown.Done():
			return t.giveUp(done, timeoutErr)
		}
	}
}

// afterStop waits for fn after Airflow stopped the task before its timeout. The timeout keeps
// running, as in Python, whose SIGTERM handler only calls on_kill. Once it has passed, fn has until
// stoppedCleanup after the stop to return.
func (t enabledExecutionTimeout) afterStop(done <-chan fnOutcome, timeoutErr error) error {
	stoppedAt := time.Now()
	select {
	case o := <-done:
		return t.settle(o, timeoutErr)
	case <-t.clock.expiredC:
	}
	cleanup := time.NewTimer(max(time.Until(stoppedAt.Add(stoppedCleanup)), 0))
	defer cleanup.Stop()
	select {
	case o := <-done:
		return t.afterTimeout(o, timeoutErr)
	case <-cleanup.C:
		return t.giveUp(done, timeoutErr)
	}
}

// giveUp returns the timeout of a task whose function has not returned by the time Run stops
// waiting for it, or the outcome of one that has. fn goes on running until the process exits.
func (t enabledExecutionTimeout) giveUp(done <-chan fnOutcome, timeoutErr error) error {
	// A select picks at random between ready cases, so an fn that has returned, maybe with a
	// FailTask error, is taken first.
	select {
	case o := <-done:
		return t.afterTimeout(o, timeoutErr)
	default:
	}
	go func() { t.logPanicAfterTimeout((<-done).panic) }()
	return timeoutErr
}

// StopTiming stops the timer. It reports false when the timeout has already passed.
func (t enabledExecutionTimeout) StopTiming() bool { return t.clock.stop() }

// ResumeTiming times the task again against the deadline it started with.
func (t enabledExecutionTimeout) ResumeTiming() { t.clock.resume() }

// fnOutcome is how the function Run calls ended: whether its own outcome stands over a timeout and
// the error it returned, or the panic it raised.
type fnOutcome struct {
	stands bool
	err    error
	panic  *taskPanic
}

// settle returns the outcome of fn, which has returned: its own, unless the timeout passed first.
func (t enabledExecutionTimeout) settle(o fnOutcome, timeoutErr error) error {
	// The clock fails to stop only when the timeout has passed, so the task cannot time out after
	// this.
	if t.clock.stop() {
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
	if o.err != nil {
		t.logger.Error("Task failed after its execution_timeout", "error", fmt.Sprint(o.err))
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

// timeoutClock times a task against its execution_timeout. It can stop timing, and time again
// against the same deadline.
type timeoutClock struct {
	mu       sync.Mutex
	deadline time.Time
	onExpire func()
	timer    *time.Timer
	// gen counts the timers armed, so that one stopped too late to stop its func does nothing.
	gen      int
	started  bool
	untimed  bool
	expired  bool
	expiredC chan struct{}
}

// start times d from now, unless timing has been stopped already, and calls onExpire at the
// timeout.
func (c *timeoutClock) start(d time.Duration, onExpire func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.started, c.deadline, c.onExpire = true, time.Now().Add(d), onExpire
	if !c.untimed {
		c.armLocked(d)
	}
}

func (c *timeoutClock) armLocked(d time.Duration) {
	c.gen++
	gen := c.gen
	c.timer = time.AfterFunc(d, func() { c.fire(gen) })
}

func (c *timeoutClock) fire(gen int) {
	c.mu.Lock()
	if gen != c.gen || c.untimed || c.expired {
		c.mu.Unlock()
		return
	}
	c.expireLocked()
	c.mu.Unlock()
	c.onExpire()
}

func (c *timeoutClock) expireLocked() {
	c.expired = true
	close(c.expiredC)
}

// stop stops timing. It reports false when the timeout has already passed: the deadline is read
// from the clock too, since the timer's func runs on another goroutine and can come late, as after
// the process was frozen.
func (c *timeoutClock) stop() bool {
	c.mu.Lock()
	if c.expired {
		c.mu.Unlock()
		return false
	}
	if c.started && !c.untimed && !time.Now().Before(c.deadline) {
		c.expireLocked()
		c.mu.Unlock()
		c.onExpire()
		return false
	}
	defer c.mu.Unlock()
	c.untimed = true
	if c.timer != nil {
		c.timer.Stop()
	}
	return true
}

// resume times again against the deadline that start set.
func (c *timeoutClock) resume() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.expired || !c.untimed {
		return
	}
	c.untimed = false
	if c.started {
		c.armLocked(max(time.Until(c.deadline), 0))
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
