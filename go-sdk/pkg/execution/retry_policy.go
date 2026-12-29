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
	"strings"
	"time"

	"github.com/apache/airflow/go-sdk/internal/retry"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// defaultTaskRetryDelay is the retry_delay of a task whose TaskSpec sets none. Airflow reads a Go
// task without one as the schema default, whatever [core] default_task_retry_delay says, so the
// runtime uses the same value.
const defaultTaskRetryDelay = 300 * time.Second

// failureHandler ends a task that failed. It asks the task's retry policy what to do and builds the
// message from the decision, as Python's _handle_current_task_failed does. The error itself goes
// to the task log only: only a decision's reason, or the bound a reschedule reached, becomes the
// retry_reason (core ADR-0021 decision 6). It also carries what the runners of a task share.
type failureHandler struct {
	details *genmodels.StartupDetails
	// settings is nil for a task handler, which has no TaskSpec.
	settings *retry.Settings
	client   *CoordinatorClient
	logger   *slog.Logger
	now      func() time.Time
}

// fail returns the message that ends a task that failed with err. A *retry.FailTaskError fails it
// at once, and a task without a policy takes the standard logic: a retry when it has one left.
func (f *failureHandler) fail(ctx context.Context, err error) any {
	var failErr *retry.FailTaskError
	if errors.As(err, &failErr) {
		return failedTaskState(f.now(), "")
	}
	// A task that Airflow stopped takes the standard logic without asking its policy. A timeout is
	// not such a stop: it reaches the policy, as AirflowTaskTimeout does.
	stopped := ctx.Err() != nil && !errors.Is(context.Cause(ctx), sdk.TaskTimeout)
	if f.policy() == nil || stopped {
		return standardFailure(f.details.TIContext.ShouldRetry, f.now(), nil, "")
	}
	// The policy runs after the task's code returned or was stopped, so a SIGTERM that cancelled
	// ctx must not cut the policy or its calls to the supervisor short.
	ctx = context.WithoutCancel(ctx)
	ti := taskInstanceOf(f.details)
	decision := retry.Evaluate(
		f.policy(), retry.NewContext(ctx, ti, f.details.TIContext.MaxTries), err, f.logger,
	)
	f.logger.InfoContext(ctx, "Retry policy decision",
		"action", string(decision.Action), "reason", decision.Reason,
	)
	return f.outcome(ctx, decision)
}

// failPanic returns the message that ends a task that panicked with r. The policy gets r when it
// is an error, and otherwise an error with its text.
func (f *failureHandler) failPanic(
	ctx context.Context,
	r any,
) any {
	return f.fail(ctx, panicError(r))
}

// panicError is r when a task panicked with an error, and otherwise an error with r's text.
func panicError(r any) error {
	if err, ok := r.(error); ok {
		return err
	}
	return errors.New(fmt.Sprint(r))
}

func (f *failureHandler) outcome(ctx context.Context, d retry.Decision) any {
	shouldRetry := f.details.TIContext.ShouldRetry
	// TODO: retry_reason is sent unmasked until the supervisor masks and truncates it (core ADR-0021
	// decision 11).

	// A NUL would fail the database write of the reason.
	reason := strings.ReplaceAll(strings.ToValidUTF8(d.Reason, "\uFFFD"), "\x00", "\uFFFD")
	switch d.Action {
	case retry.ActionFail:
		return failedTaskState(f.now(), reason)
	case retry.ActionRetry:
		return standardFailure(shouldRetry, f.now(), d.Delay, reason)
	case retry.ActionReschedule:
		return f.reschedule(ctx, d, reason)
	default:
		return standardFailure(shouldRetry, f.now(), nil, "")
	}
}

func (f *failureHandler) reschedule(ctx context.Context, d retry.Decision, reason string) any {
	shouldRetry := f.details.TIContext.ShouldRetry
	limit, err := f.rescheduleLimit(ctx, d)
	if err != nil {
		// Python would raise here. A failed lookup must not decide the task's fate, so the standard
		// logic applies.
		f.logger.WarnContext(ctx,
			"Cannot read when the task was first rescheduled, so the standard retry logic applies",
			"error", err,
		)
		return standardFailure(shouldRetry, f.now(), nil, "")
	}
	now := f.now().UTC()
	if limit == "" {
		delay := f.retryDelay()
		if d.Delay != nil {
			delay = *d.Delay
		}
		date := now.Add(delay)
		f.logger.InfoContext(ctx, "Retry policy rescheduled the task",
			"reschedule_date", date,
			"reschedule_count", f.details.TIContext.TaskRescheduleCount,
			"max_reschedules", d.MaxReschedules,
			"reschedule_timeout", d.RescheduleTimeout,
		)
		return genmodels.RescheduleTask{
			RescheduleDate: genmodels.Time(date),
			EndDate:        genmodels.Time(now),
		}
	}
	f.logger.InfoContext(ctx, "Reschedule limit reached, applying the standard retry logic",
		"limit", limit,
	)
	text := "Reschedule limit reached (" + limit + ")"
	if reason != "" {
		text += ": " + reason
	}
	return standardFailure(shouldRetry, now, nil, text)
}

// rescheduleLimit names the bound that stops a reschedule, or returns "" when it may go ahead. Both
// bounds count every reschedule of the try, whatever caused it, and max_reschedules is checked
// first, as in Python.
func (f *failureHandler) rescheduleLimit(ctx context.Context, d retry.Decision) (string, error) {
	tiContext := f.details.TIContext
	count := tiContext.TaskRescheduleCount
	if d.MaxReschedules > 0 && count >= d.MaxReschedules {
		return fmt.Sprintf("max_reschedules=%d", d.MaxReschedules), nil
	}
	if d.RescheduleTimeout == 0 || count == 0 {
		return "", nil
	}
	var first *time.Time
	if tiContext.FirstTaskRescheduleStartDate != nil {
		t := time.Time(*tiContext.FirstTaskRescheduleStartDate)
		first = &t
	} else {
		// A server that does not send the date has the supervisor look it up, for the first try of
		// the task's current run of retries, as Python's get_first_reschedule_date does.
		var err error
		first, err = f.client.taskRescheduleStartDate(ctx, tiContext.MaxTries-f.retries()+1)
		if err != nil {
			return "", err
		}
	}
	if first != nil && f.now().Sub(*first) >= d.RescheduleTimeout {
		return "reschedule_timeout=" + pythonTimedelta(d.RescheduleTimeout), nil
	}
	return "", nil
}

func (f *failureHandler) policy() retry.Policy {
	if f.settings == nil {
		return nil
	}
	return f.settings.Policy
}

// retries is the task's Retries. Airflow reads a Go task without one as 0, whatever [core]
// default_task_retries says.
func (f *failureHandler) retries() int {
	if f.settings == nil || f.settings.Retries == nil {
		return 0
	}
	return *f.settings.Retries
}

func (f *failureHandler) retryDelay() time.Duration {
	if f.settings != nil && f.settings.RetryDelay != nil {
		return *f.settings.RetryDelay
	}
	return defaultTaskRetryDelay
}

// standardFailure is the standard logic of a failure: RetryTask when ti_context.should_retry is
// set, and otherwise a failed TaskState. delay and reason are left out when unset.
func standardFailure(shouldRetry bool, now time.Time, delay *time.Duration, reason string) any {
	if !shouldRetry {
		return failedTaskState(now, reason)
	}
	msg := genmodels.RetryTask{EndDate: genmodels.Time(now.UTC())}
	if delay != nil {
		// A pointer, because omitempty drops a float 0 from the frame, and a delay of 0 is an
		// immediate retry rather than the task's retry_delay.
		seconds := delay.Seconds()
		msg.RetryDelaySeconds = &seconds
	}
	if reason != "" {
		msg.RetryReason = reason
	}
	return msg
}

func failedTaskState(now time.Time, reason string) genmodels.TaskState {
	msg := genmodels.TaskState{
		State:   genmodels.TaskStateStateFailed,
		EndDate: genmodels.TimePtr(now.UTC()),
	}
	if reason != "" {
		msg.RetryReason = reason
	}
	return msg
}

// pythonTimedelta writes d as Python's str(timedelta) does, such as "1:00:00" or
// "2 days, 0:30:00", at the microseconds a timedelta keeps.
func pythonTimedelta(d time.Duration) string {
	// timedelta rounds a fraction of a microsecond half to even.
	micros := int64(math.RoundToEven(float64(d) / float64(time.Microsecond)))
	const perDay = 86_400 * 1_000_000
	days, inDay := micros/perDay, micros%perDay
	seconds, fraction := inDay/1_000_000, inDay%1_000_000
	text := fmt.Sprintf("%d:%02d:%02d", seconds/3600, seconds%3600/60, seconds%60)
	if fraction > 0 {
		text += fmt.Sprintf(".%06d", fraction)
	}
	switch {
	case days == 1:
		text = "1 day, " + text
	case days > 1:
		text = fmt.Sprintf("%d days, %s", days, text)
	}
	return text
}

// taskRescheduleStartDate asks the supervisor when try tryNumber of this task instance was first
// rescheduled. It returns nil when the try has no reschedule.
func (c *CoordinatorClient) taskRescheduleStartDate(
	ctx context.Context,
	tryNumber int,
) (*time.Time, error) {
	resp, err := c.comm.Communicate(ctx, genmodels.GetTaskRescheduleStartDate{
		TIID: c.tiID, TryNumber: &tryNumber,
	})
	if err != nil {
		return nil, err
	}
	var result genmodels.TaskRescheduleStartDate
	if err := decodeBody(resp, &result); err != nil {
		return nil, fmt.Errorf("decoding task reschedule start date: %w", err)
	}
	if result.StartDate == nil {
		return nil, nil
	}
	start := time.Time(*result.StartDate)
	return &start, nil
}
