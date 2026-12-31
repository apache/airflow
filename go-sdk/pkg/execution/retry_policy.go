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
	"strconv"
	"strings"
	"time"

	"github.com/apache/airflow/go-sdk/internal/retry"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
)

// A task whose TaskSpec sets no Retries or RetryDelay takes [core] default_task_retries or
// [core] default_task_retry_delay, as Airflow does when it loads the Dag. The runtime reads them
// from these variables, the delay as a whole number of seconds, which the coordinator passes once
// core ADR-0021 decision 6 is in.
const (
	defaultTaskRetriesEnv    = "AIRFLOW__CORE__DEFAULT_TASK_RETRIES"
	defaultTaskRetryDelayEnv = "AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY"
)

// TODO: drop these fallbacks once the coordinator passes the variables (core ADR-0021 decision 6).
const (
	fallbackTaskRetries    = 0
	fallbackTaskRetryDelay = 300
)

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
	getenv   func(string) string
}

// fail returns the message that ends a task that failed with err. A *retry.FailTaskError fails it
// at once, and a task without a policy takes the standard logic: a retry when it has one left.
func (f *failureHandler) fail(ctx context.Context, err error) any {
	if wrapsFailTask(err) {
		return failedTaskState(f.now(), "")
	}
	// A task that Airflow stopped asks its policy too, as in Python, whose SIGTERM handler only calls
	// on_kill, so the error the task then raises reaches the policy.
	if f.policy() == nil {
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

// wrapsFailTask reports whether err wraps a *retry.FailTaskError.
func wrapsFailTask(err error) bool {
	var failErr *retry.FailTaskError
	return walkSafely(func() bool { return errors.As(err, &failErr) })
}

// walkSafely returns what find, an errors.Is or errors.As over an error, returns, or false when it
// panics: the Unwrap of a typed-nil error such as a nil *url.Error reads a field of nil.
func walkSafely(find func() bool) (found bool) {
	defer func() {
		if recover() != nil {
			found = false
		}
	}()
	return find()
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
		var settingErr *envSettingError
		if errors.As(err, &settingErr) {
			f.warnUnreadableSetting(ctx, settingErr)
			return standardFailure(shouldRetry, f.now(), nil, "")
		}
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
		delay, err := f.rescheduleDelay(d)
		if err != nil {
			f.warnUnreadableSetting(ctx, err)
			return standardFailure(shouldRetry, now, nil, "")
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
		retries, settingErr := f.retries()
		if settingErr != nil {
			return "", settingErr
		}
		var err error
		first, err = f.client.taskRescheduleStartDate(ctx, tiContext.MaxTries-retries+1)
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

// retries is the task's Retries, or else [core] default_task_retries.
func (f *failureHandler) retries() (int, *envSettingError) {
	if f.settings != nil && f.settings.Retries != nil {
		return *f.settings.Retries, nil
	}
	return envInt(f.getenv, defaultTaskRetriesEnv, "a whole number", fallbackTaskRetries)
}

// rescheduleDelay is the delay of d, or else the task's RetryDelay, or else
// [core] default_task_retry_delay.
func (f *failureHandler) rescheduleDelay(d retry.Decision) (time.Duration, *envSettingError) {
	if d.Delay != nil {
		return *d.Delay, nil
	}
	if f.settings != nil && f.settings.RetryDelay != nil {
		return *f.settings.RetryDelay, nil
	}
	seconds, err := envInt(
		f.getenv, defaultTaskRetryDelayEnv, "a whole number of seconds", fallbackTaskRetryDelay,
	)
	if err != nil {
		return 0, err
	}
	return time.Duration(seconds) * time.Second, nil
}

// envSettingError is a variable whose value the runtime cannot read.
type envSettingError struct {
	name, raw, want string
}

func (e *envSettingError) Error() string {
	return fmt.Sprintf("%q is not %s", e.raw, e.want)
}

// envInt reads a whole number in the int32 range from the variable name, or returns fallback when
// it is unset. As Python's conf.getint, it takes an integer or a float with a whole value, such as
// "3.0". want says what the value has to be, for the error.
func envInt(
	getenv func(string) string, name, want string, fallback int,
) (int, *envSettingError) {
	raw := strings.TrimSpace(getenv(name))
	if raw == "" {
		return fallback, nil
	}
	if value, err := strconv.ParseInt(raw, 10, 32); err == nil {
		return int(value), nil
	}
	// ParseFloat takes underscores only between digits, as Python does, but also hexadecimal, which
	// Python's float does not.
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || strings.ContainsAny(raw, "xX") || value != math.Trunc(value) ||
		value < math.MinInt32 || value > math.MaxInt32 {
		return 0, &envSettingError{name: name, raw: raw, want: want}
	}
	return int(value), nil
}

// warnUnreadableSetting logs that err's variable cannot be read, so the standard logic applies.
func (f *failureHandler) warnUnreadableSetting(ctx context.Context, err *envSettingError) {
	f.logger.WarnContext(ctx,
		fmt.Sprintf("Cannot read %s, so the standard retry logic applies", err.name),
		"error", err,
	)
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
