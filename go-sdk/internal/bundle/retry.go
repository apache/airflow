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

package bundle

import "github.com/apache/airflow/go-sdk/internal/retry"

// RetryCarrier is embedded in a Task that comes from airflow.Dag, so that the runtime reads the
// retry settings of the task it looked up. A task handler has none, since airflow.TaskHandler
// takes no TaskSpec.
type RetryCarrier struct {
	settings *retry.Settings
}

// RetrySettings returns the retry settings of the task, or nil for a task without any.
func (c *RetryCarrier) RetrySettings() *retry.Settings { return c.settings }

// SetRetrySettings sets the retry settings of the task, before the runtime looks it up.
func (c *RetryCarrier) SetRetrySettings(settings *retry.Settings) { c.settings = settings }

// RetrySettingsOf returns the retry settings that task carries, or nil for a task that carries
// none.
func RetrySettingsOf(task Task) *retry.Settings {
	if carrier, ok := task.(interface{ RetrySettings() *retry.Settings }); ok {
		return carrier.RetrySettings()
	}
	return nil
}

// SetRetrySettings gives settings to task, and reports whether task can carry them.
func SetRetrySettings(task Task, settings *retry.Settings) bool {
	carrier, ok := task.(interface{ SetRetrySettings(*retry.Settings) })
	if ok {
		carrier.SetRetrySettings(settings)
	}
	return ok
}
