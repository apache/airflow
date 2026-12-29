/*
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

package org.apache.airflow.e2e.nativedag;

import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import org.apache.airflow.sdk.*;

/**
 * A loop declared with the interface API whose gate never says stop, so the gate fails at the
 * loop's bound without the retry it has, and {@code after} never runs.
 */
public class CappedLoopDag {
  public static class Check implements Task {
    @Override
    public void execute(Context context, Client client) {
      client.setXCom(context.loop().index);
    }
  }

  public static class ReachedTen implements UntilTask {
    @Override
    public LoopDecision check(Context context, Client client) {
      Integer checked = context.loop().getResult(Integer.class);
      return new LoopDecision(checked >= 10);
    }
  }

  public static class After implements Task {
    @Override
    public void execute(Context context, Client client) {}
  }

  public static DagDef build() {
    DagDef dag = new DagDef("java_native_loop_capped_e2e").config("queue", QUEUE);
    LoopRef poll = dag.loop("poll", 2);
    poll.task("check", Check.class);
    poll.until("reached_ten", ReachedTen.class).config("retries", 1);
    poll.before(dag.task("after", After.class));
    return dag;
  }
}
