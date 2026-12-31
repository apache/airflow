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

package airflow

import (
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/apache/airflow/go-sdk/internal/bundle"
)

// Core finds the gate of a loop by this task type, whatever language runs it (ADR-0017 decision 2
// in airflow-core/adr/lang-sdk). The UI shows the gate as a LoopGateOperator in every language.
const loopGateTaskType = "LoopGateOperator"

// fixedCountGateID is the task_id of the gate of a loop with no [Until], as Python names it.
const fixedCountGateID = "__loop_gate"

// LoopDecision is what an until function returns: whether the loop stops after this iteration, and
// why. Reason is optional. It goes to the task log and to Airflow, which keeps it with the gate
// task instance. The supervisor masks the secrets that the task registered in it, and cuts it to
// 512 bytes.
//
// An until function can return a bool instead, which is a decision with no reason.
type LoopDecision struct {
	Stop   bool
	Reason string
}

// LoopOption is an option of [TaskGroupRef.Loop]. [Until] is the only one. Its only method is
// unexported, so a type outside this package cannot declare it.
type LoopOption interface{ applyLoop(*loopConfig) error }

type loopConfig struct {
	until     any
	untilOpts []TaskOption
	hasUntil  bool
}

type untilOption struct {
	fn   any
	opts []TaskOption
}

func (u untilOption) applyLoop(c *loopConfig) error {
	if c.hasUntil {
		return errors.New("got more than one airflow.Until; a loop has one gate")
	}
	c.until, c.untilOpts, c.hasUntil = u.fn, u.opts, true
	return nil
}

// Until gives a loop the function that its gate runs after each iteration, to decide whether
// another one follows. fn takes a [Context] first and the inputs that opts wire after it, as any
// task function does, and returns (LoopDecision, error) or (bool, error):
//
//	func accurateEnough(actx airflow.Context, result Metrics) (airflow.LoopDecision, error)
//
// opts are the options of the gate task, which is an ordinary task: [Inputs] wires its data, and a
// [TaskSpec] sets its attributes. Wire the loop's terminal task into Inputs, and registration checks
// the decision's parameter against what the terminal task returns.
//
// The gate's task_id is the TaskID of a TaskSpec, which Loop uses as it is, or else the name of fn
// under the group's prefix. When a task of the Dag already takes that name, the gate gets a
// numbered one, as Python's get_unique_task_id gives it: check, then check__1, check__2 and so on.
// The TaskSpec cannot set TriggerRule, DependsOnPast, WaitForDownstream, StartDate or EndDate,
// which would change when the gate runs.
//
// An error that fn returns fails the gate like any other task, and the gate retries as its
// retries allow. A decision to continue at the loop's last iteration fails the gate without a
// retry, as does a Reason that is not valid UTF-8 or holds a NUL character. An fn that returns
// [SkipTask], or an error that wraps it, ends the gate as skipped, and Airflow starts no further
// iteration.
func Until(fn any, opts ...TaskOption) LoopOption { return untilOption{fn: fn, opts: opts} }

// LoopRef is a task loop that [TaskGroupRef.Loop] made of a task group. It is a [Node], so
// [LoopRef.Before] and [LoopRef.After] order the whole loop, every iteration of it, against a task
// or a task group.
type LoopRef struct {
	group         *TaskGroupRef
	maxIterations int
	hasUntil      bool
	// gate is the task that decides after each iteration whether another follows. It is nil while
	// Loop is still adding it.
	gate *TaskRef
	// terminal is the single last task of the body. Its result is each iteration's answer.
	terminal *TaskRef
	// bodyEdges are the edges between tasks that Loop added for the group edges inside the body,
	// which a Loop that fails takes back.
	bodyEdges []expandedEdge
}

// Loop turns g into a task loop, which runs the tasks of g again and again, up to maxIterations
// times. A gate task, which Loop adds to g, runs after each iteration and decides whether another
// follows. With [Until], the gate runs the function that Until gives it. Without one, the loop
// runs maxIterations times:
//
//	refine := dag.TaskGroup("refine")
//	improved := refine.Task(improve)
//	evaluated := refine.Task(evaluate, airflow.Inputs(improved))
//	refinement := refine.Loop(10, airflow.Until(accurateEnough, airflow.Inputs(evaluated)))
//
//	dag.Task(report, airflow.Inputs(evaluated))  // every iteration's result
//	refinement.Before(dag.Task(cleanup))         // after the whole loop
//
// The tasks of g are the body of the loop. The body ends in exactly one task, its terminal task,
// whose result is the answer of an iteration. Loop orders the terminal task before the gate.
//
// Loop closes g: add every task of the body, and every edge between them, before Loop. A task in
// the body reads the loop's iteration and the previous iteration's answer with [Context.Loop].
//
// A task outside the loop runs after the whole loop, when the gate has stopped it. One that takes
// the result of a task of the body through Inputs reads every iteration of it, so its parameter has
// to be an [XComSequence]. Registration rejects any other type there, and an XComSequence parameter
// for a task that is not in a loop.
//
// A body task cannot be the upstream end of an edge that only orders, to a task outside the loop.
// Order the whole loop with the LoopRef instead.
//
// Loop panics if:
//   - g is not the TaskGroupRef that DagRef.TaskGroup or TaskGroupRef.TaskGroup returned
//   - maxIterations is less than 1
//   - an option is nil, or opts holds more than one Until
//   - g is already a loop, is inside a loop, or holds one, since loops do not nest
//   - g holds no task, holds a task from Setup or Teardown, or its tasks do not end in exactly one
//     task
//   - an edge that only orders leads from a task in g, or from a group in g, to a node outside g
//   - a task outside g expands over a task in g, which only an [XComSequence] can read from
//     outside the loop
//   - the function or options of Until are not valid for a task, or fn does not return
//     (LoopDecision, error) or (bool, error)
//   - the TaskSpec of Until sets TriggerRule, DependsOnPast, WaitForDownstream, StartDate or
//     EndDate, or a TaskID that a task of the Dag already has
//   - the Dag is already registered
func (g *TaskGroupRef) Loop(maxIterations int, opts ...LoopOption) *LoopRef {
	const method = "airflow.TaskGroupRef.Loop"
	d := g.groupDag(method)
	var cfg loopConfig
	for i, opt := range opts {
		switch opt.(type) {
		case nil:
			panic(fmt.Sprintf("%s: task group %q of Dag %q: opts[%d] is nil",
				method, g.groupID, d.dagID, i))
		case untilOption:
		default:
			panic(fmt.Sprintf(
				"%s: task group %q of Dag %q: opts[%d] has type %T, "+
					"which is not an option that package airflow defines",
				method, g.groupID, d.dagID, i, opt,
			))
		}
		if err := opt.applyLoop(&cfg); err != nil {
			panic(fmt.Sprintf("%s: task group %q of Dag %q: %v", method, g.groupID, d.dagID, err))
		}
	}
	if maxIterations < 1 {
		panic(fmt.Sprintf(
			"%s: task group %q of Dag %q got maxIterations %d; a loop runs at least once",
			method, g.groupID, d.dagID, maxIterations,
		))
	}
	if _, ok := cfg.until.(TriggerDagRunTask); ok {
		panic(fmt.Sprintf(
			"%s: task group %q of Dag %q: the function of airflow.Until comes from "+
				"airflow.TriggerDagRun, but a gate runs a Go function that returns "+
				"(airflow.LoopDecision, error) or (bool, error)",
			method, g.groupID, d.dagID,
		))
	}
	if field := findGateTimingField(cfg.untilOpts); field != "" {
		panic(fmt.Sprintf(
			"%s: task group %q of Dag %q: the TaskSpec of airflow.Until sets %s, which would "+
				"change when the gate runs; the gate has to run after every iteration",
			method, g.groupID, d.dagID, field,
		))
	}
	loop := &LoopRef{group: g, maxIterations: maxIterations, hasUntil: cfg.hasUntil}
	gateFn, gateOpts := d.prepareGate(method, loop, cfg)

	// The gate is added through addTask, which takes the lock itself. From the moment prepareGate
	// sets g.loop, addTask and addGroup let nothing but the gate into g.
	defer func() {
		if r := recover(); r != nil {
			d.mu.Lock()
			if g.loop == loop {
				g.loop = nil
				d.removeEdgesLocked(loop.bodyEdges)
			}
			d.mu.Unlock()
			panic(r)
		}
	}()
	d.addTask(method, g, gateFn, gateOpts, loop, false, false, false)

	d.mu.Lock()
	defer d.mu.Unlock()
	d.addEdgeLocked(loop.terminal, loop.gate, "")
	return loop
}

// prepareGate checks that g can become the loop and finds its terminal task. It records the loop
// on g, and returns the function and the options to add the gate with, its task_id settled. It
// panics for every reason that Loop lists apart from the gate itself.
func (d *DagRef) prepareGate(method string, loop *LoopRef, cfg loopConfig) (any, []TaskOption) {
	g := loop.group
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.registered {
		panic(fmt.Sprintf(
			"%s: Dag %q has already been registered; make every loop before Register",
			method, d.dagID,
		))
	}
	d.checkGroupLocked(method, g)
	if g.loop != nil {
		panic(fmt.Sprintf("%s: task group %q of Dag %q is already a loop; call Loop once",
			method, g.groupID, d.dagID))
	}
	if outer := g.parent.enclosingLoop(); outer != nil {
		panic(fmt.Sprintf(
			"%s: task group %q of Dag %q is inside loop %q, and loops do not nest",
			method, g.groupID, d.dagID, outer.group.groupID,
		))
	}
	for _, other := range d.groups {
		if other.loop != nil && g.holds(nodeEndpoint{group: other}) {
			panic(fmt.Sprintf(
				"%s: task group %q of Dag %q holds loop %q, and loops do not nest",
				method, g.groupID, d.dagID, other.groupID,
			))
		}
	}
	members := g.members()
	if len(members) == 0 {
		panic(fmt.Sprintf(
			"%s: task group %q of Dag %q holds no task; add the tasks of the loop's body "+
				"before Loop",
			method, g.groupID, d.dagID,
		))
	}
	for _, task := range members {
		if task.isSetup || task.isTeardown {
			kind := "setup"
			if task.isTeardown {
				kind = "teardown"
			}
			panic(fmt.Sprintf(
				"%s: task group %q of Dag %q holds %s task %q; a loop body cannot hold a setup or "+
					"teardown task (ADR-0023)",
				method, g.groupID, d.dagID, kind, task.taskID,
			))
		}
	}
	d.checkLoopExitsLocked(method, g, members)
	loop.bodyEdges = d.expandBodyEdgesLocked(g)

	inside := make(map[*TaskRef]bool, len(members))
	for _, task := range members {
		inside[task] = true
	}
	var leaves []*TaskRef
	for _, task := range members {
		if !slices.ContainsFunc(task.downstreams, func(t *TaskRef) bool { return inside[t] }) {
			leaves = append(leaves, task)
		}
	}
	if len(leaves) != 1 {
		d.removeEdgesLocked(loop.bodyEdges)
		panic(fmt.Sprintf(
			"%s: the body of loop %q of Dag %q has to end in exactly one task, its terminal "+
				"task, but it ends in %s; add an edge so that one task comes after the others",
			method, g.groupID, d.dagID, strings.Join(quoted(taskIDs(leaves)), ", "),
		))
	}
	loop.terminal = leaves[0]

	gateFn, gateOpts := any(fixedCountGate), []TaskOption{TaskSpec{TaskID: fixedCountGateID}}
	if cfg.hasUntil {
		gateFn, gateOpts = cfg.until, slices.Clone(cfg.untilOpts)
	}
	// A TaskID the author gave is used as it is, so addTask panics when it clashes, as it does for
	// any task. Only a name the gate falls back on is numbered.
	if name, given := gateName(cfg.hasUntil, gateFn, gateOpts); name != "" && !given {
		gateOpts = withTaskID(gateOpts, d.uniqueTaskIDLocked(g, name))
	}
	g.loop = loop
	return gateFn, gateOpts
}

// fixedCountGate stands in for the function of the gate of a loop with no Until. The gate runs no
// function: it counts.
func fixedCountGate(Context) error { return nil }

// gateName returns the task_id the gate asks for before it is numbered: the TaskID of a TaskSpec,
// the name of the until function, or __loop_gate. given is true for the TaskID of a TaskSpec. It
// returns "" when it finds none, and addTask then reports that the function has no name.
func gateName(hasUntil bool, fn any, opts []TaskOption) (name string, given bool) {
	if !hasUntil {
		return fixedCountGateID, false
	}
	if spec := findTaskSpec(opts); spec != nil && spec.TaskID != "" {
		return spec.TaskID, true
	}
	if reflect.ValueOf(fn).Kind() != reflect.Func || reflect.ValueOf(fn).IsNil() {
		return "", false
	}
	name, _ = taskIDFromFuncName(funcName(fn))
	return name, false
}

// findTaskSpec returns the first TaskSpec of opts, or nil when opts holds none.
func findTaskSpec(opts []TaskOption) *TaskSpec {
	for _, opt := range opts {
		switch spec := opt.(type) {
		case TaskSpec:
			return &spec
		case *TaskSpec:
			if spec != nil {
				return spec
			}
		}
	}
	return nil
}

// findGateTimingField returns the name of the first TaskSpec field in opts that would change when
// a loop's gate runs, or "" when opts sets none. Airflow's own loop gate takes none of them.
func findGateTimingField(opts []TaskOption) string {
	spec := findTaskSpec(opts)
	switch {
	case spec == nil:
		return ""
	case spec.TriggerRule != "":
		return "TriggerRule"
	case spec.DependsOnPast:
		return "DependsOnPast"
	case spec.WaitForDownstream:
		// It sets DependsOnPast, as Python's BaseOperator does.
		return "WaitForDownstream"
	case !spec.StartDate.IsZero():
		return "StartDate"
	case !spec.EndDate.IsZero():
		return "EndDate"
	}
	return ""
}

// withTaskID returns opts with the TaskID of each TaskSpec set to taskID, or with a TaskSpec that
// sets it when opts holds none. A *TaskSpec is copied, so the caller's spec keeps its own TaskID.
func withTaskID(opts []TaskOption, taskID string) []TaskOption {
	found := false
	for i, opt := range opts {
		switch spec := opt.(type) {
		case TaskSpec:
			spec.TaskID = taskID
			opts[i], found = spec, true
		case *TaskSpec:
			if spec != nil {
				copied := *spec
				copied.TaskID = taskID
				opts[i], found = copied, true
			}
		}
	}
	if !found {
		opts = append(opts, TaskSpec{TaskID: taskID})
	}
	return opts
}

// numberedSuffix matches the __<n> that get_unique_task_id appends to a task_id.
var numberedSuffix = regexp.MustCompile(`__\d+$`)

// uniqueTaskIDLocked returns taskID, or a numbered form of it when the task_id that g gives it is
// taken by a task of d, as Python's get_unique_task_id numbers it. It returns the ID without the
// group's prefix. The caller holds d.mu.
func (d *DagRef) uniqueTaskIDLocked(g *TaskGroupRef, taskID string) string {
	full := g.childID(taskID)
	if _, taken := d.tasksByID[full]; !taken {
		return taskID
	}
	prefix := numberedSuffix.ReplaceAllString(full, "")
	highest := 0
	for id := range d.tasksByID {
		suffix, ok := strings.CutPrefix(id, prefix+"__")
		if !ok {
			continue
		}
		if n, err := strconv.Atoi(suffix); err == nil && n > highest && strconv.Itoa(n) == suffix {
			highest = n
		}
	}
	return numberedSuffix.ReplaceAllString(taskID, "") + "__" + strconv.Itoa(highest+1)
}

// checkLoopExitsLocked panics if an edge that only orders leads from a task in g, or from a group
// in g, to a node outside g. members holds the tasks in g. The caller holds d.mu.
func (d *DagRef) checkLoopExitsLocked(method string, g *TaskGroupRef, members []*TaskRef) {
	for _, task := range members {
		for _, downstream := range task.downstreams {
			if g.holds(nodeEndpoint{task: downstream}) {
				continue
			}
			// An expand is checked first: the same task can also pass the result plainly.
			if expandsOver(downstream, task) {
				panic(fmt.Sprintf(
					"%s: task %q of Dag %q cannot expand over task %q of loop %q from outside the "+
						"loop; only a task of the same loop can expand over its output",
					method, downstream.taskID, d.dagID, task.taskID, g.groupID,
				))
			}
			if takesResultOf(downstream, task) {
				continue
			}
			panic(loopExitMessage(method, d.dagID, g, nodeEndpoint{task: task},
				nodeEndpoint{task: downstream}))
		}
	}
	for _, edge := range d.groupEdges {
		if g.holds(edge.upstream) && !g.holds(edge.downstream) {
			panic(loopExitMessage(method, d.dagID, g, edge.upstream, edge.downstream))
		}
	}
}

func loopExitMessage(method, dagID string, g *TaskGroupRef, from, to nodeEndpoint) string {
	return fmt.Sprintf(
		"%s: Dag %q: %s is in the body of loop %q, so an edge that only orders cannot lead from "+
			"it to %s outside the loop; order the whole loop with the *airflow.LoopRef that "+
			"TaskGroupRef.Loop returns",
		method, dagID, from.describe(), g.groupID, to.describe(),
	)
}

// expandsOver reports whether task expands over the result of upstream, which makes an edge
// between them carry data.
func expandsOver(task, upstream *TaskRef) bool {
	return slices.ContainsFunc(task.inputs, func(input taskInput) bool {
		return input.expand != nil && slices.Contains(input.expand.refs(), upstream)
	})
}

// takesResultOf reports whether task takes the result of upstream through Inputs, which makes an
// edge between them carry data.
func takesResultOf(task, upstream *TaskRef) bool {
	return slices.ContainsFunc(task.inputs, func(input taskInput) bool {
		return !input.literal && input.ref == upstream
	})
}

// expandBodyEdgesLocked adds the edges between tasks that the group edges inside g stand for, so
// that the terminal task of the loop can be found, and returns the edges it added. Loop closes g,
// so no later edge changes what they expand into, and registration finds the edges there already.
// The caller holds d.mu.
func (d *DagRef) expandBodyEdgesLocked(g *TaskGroupRef) []expandedEdge {
	var inside []groupEdge
	for _, edge := range d.groupEdges {
		if g.holds(edge.upstream) && g.holds(edge.downstream) {
			inside = append(inside, edge)
		}
	}
	expansion := newGroupExpansion(inside)
	var added []expandedEdge
	for _, edge := range inside {
		for _, upstream := range expansion.tasksAt(edge.upstream, false) {
			for _, downstream := range expansion.tasksAt(edge.downstream, true) {
				key := edgeKey{upstream: upstream.taskID, downstream: downstream.taskID}
				if _, exists := d.edgeLabels[key]; !exists {
					d.addEdgeLocked(upstream, downstream, "")
					added = append(added, expandedEdge{key: key})
				}
			}
		}
	}
	return added
}

// members returns the tasks in g, nested groups included, in the order they were added.
func (g *TaskGroupRef) members() []*TaskRef {
	var found []*TaskRef
	for _, task := range g.dag.tasks {
		if g.holds(nodeEndpoint{task: task}) {
			found = append(found, task)
		}
	}
	return found
}

// enclosingLoop returns the loop that g is, or that a group holding g is, and nil when there is
// none. g may be nil, for the Dag itself.
func (g *TaskGroupRef) enclosingLoop() *LoopRef {
	for group := g; group != nil; group = group.parent {
		if group.loop != nil {
			return group.loop
		}
	}
	return nil
}

// closedLoop returns the loop that holds g, or that g is, once Loop has closed it.
func (g *TaskGroupRef) closedLoop() *LoopRef {
	if loop := g.enclosingLoop(); loop != nil && loop.gate != nil {
		return loop
	}
	return nil
}

// bodyLoop returns the closed loop whose body holds e, and nil when there is none. A loop's own
// group is not in its body, and neither is its gate.
func (e nodeEndpoint) bodyLoop() *LoopRef {
	loop := e.container().closedLoop()
	if loop == nil || (e.task != nil && e.task == loop.gate) {
		return nil
	}
	return loop
}

// checkLoopEdgeLocked panics if the edge from upstream to downstream would change the body of a
// loop that Loop closed, or would only order a task of a body before a node outside its loop.
// exists says that the Dag has the edge already, which declaring again only relabels. The caller
// holds d.mu.
func (d *DagRef) checkLoopEdgeLocked(where string, upstream, downstream nodeEndpoint, exists bool) {
	loop := upstream.bodyLoop()
	if loop == nil || exists {
		return
	}
	if loop.group.holds(downstream) {
		panic(fmt.Sprintf(
			"%s: Dag %q: %s and %s are in the body of loop %q, which TaskGroupRef.Loop has "+
				"closed; declare every edge of the body before Loop",
			where, d.dagID, upstream.describe(), downstream.describe(), loop.group.groupID,
		))
	}
	panic(loopExitMessage(where, d.dagID, loop.group, upstream, downstream))
}

// wrap wraps fn as the gate of l: a function of the until option, or fixedCountGate.
func (l *LoopRef) wrap(fn any) (bundle.Task, error) {
	if !l.hasUntil {
		return bundle.NewFixedCountLoopGate(), nil
	}
	fnType := reflect.TypeOf(fn)
	if fnType.NumOut() != 2 || fnType.Out(1) != reflect.TypeFor[error]() ||
		(fnType.Out(0) != reflect.TypeFor[LoopDecision]() &&
			fnType.Out(0) != reflect.TypeFor[bool]()) {
		return nil, fmt.Errorf(
			"%s returns %s, but an until function must return (airflow.LoopDecision, error) "+
				"or (bool, error)",
			funcName(fn), describeResults(fnType),
		)
	}
	return bundle.NewLoopGate(fn, decideLoop)
}

func (l *LoopRef) bind(task *TaskRef) { l.gate = task }

// decideLoop reads what an until function returned. wrap has checked its type.
func decideLoop(result any) (bundle.LoopDecision, error) {
	switch result := result.(type) {
	case bool:
		return bundle.LoopDecision{Stop: result}, nil
	case LoopDecision:
		return bundle.LoopDecision{Stop: result.Stop, Reason: result.Reason}, nil
	}
	return bundle.LoopDecision{}, fmt.Errorf(
		"an until function returns airflow.LoopDecision or bool, not %T", result,
	)
}

func (*LoopRef) node() {}

// Before makes the loop an upstream of every node: they run once the gate has stopped the loop.
// It is [TaskGroupRef.Before] with the loop's group at one end, and panics for the same reasons.
func (l *LoopRef) Before(nodes ...Node) Node { return declareEdges(l, nodes, dirBefore) }

// After makes the loop a downstream of every node: its first iteration runs after them. It is
// [TaskGroupRef.After] with the loop's group at one end, and panics for the same reasons.
func (l *LoopRef) After(nodes ...Node) Node { return declareEdges(l, nodes, dirAfter) }

// rewireLoopExitsLocked makes the gate of each loop of d its only way out, as Python's create_loop
// does: an edge from a task of a body to a task outside the loop leaves from the gate instead. The
// task outside reads every iteration, and only the gate knows when the last has run. It returns a
// function that puts the edges back, for a registration that fails. The caller holds d.mu.
func (d *DagRef) rewireLoopExitsLocked() (undo func()) {
	type moved struct {
		from, to *TaskRef
		label    string
		// added says that the edge from the gate is new, and not one the Dag had already.
		added bool
	}
	var done []moved
	for _, g := range d.groups {
		loop := g.loop
		if loop == nil {
			continue
		}
		for _, task := range g.members() {
			if task == loop.gate {
				continue
			}
			for _, downstream := range slices.Clone(task.downstreams) {
				if g.holds(nodeEndpoint{task: downstream}) {
					continue
				}
				label := d.edgeLabels[edgeKey{upstream: task.taskID, downstream: downstream.taskID}]
				d.removeEdgeLocked(task, downstream)
				key := edgeKey{upstream: loop.gate.taskID, downstream: downstream.taskID}
				existing, exists := d.edgeLabels[key]
				d.addEdgeLocked(loop.gate, downstream, mergeLabel(existing, label))
				done = append(done, moved{from: task, to: downstream, label: label, added: !exists})
			}
		}
	}
	return func() {
		for i := len(done) - 1; i >= 0; i-- {
			m := done[i]
			gate := m.from.group.enclosingLoop().gate
			if m.added {
				d.removeEdgeLocked(gate, m.to)
			}
			d.addEdgeLocked(m.from, m.to, m.label)
		}
	}
}

// loopGatesOnLocked explains each loop gate on cycle, whose edges the author did not declare, as
// a suffix for the message of the cycle. It returns "" when no gate is on it. The caller holds
// d.mu.
func (d *DagRef) loopGatesOnLocked(cycle []string) string {
	var note strings.Builder
	for _, g := range d.groups {
		if g.loop != nil && slices.Contains(cycle, g.loop.gate.taskID) {
			fmt.Fprintf(&note, "; %s is the gate of loop %q, which takes over every edge "+
				"that leaves the loop's body", g.loop.gate.taskID, g.groupID)
		}
	}
	return note.String()
}

// removeEdgeLocked removes the edge from upstream to downstream. The caller holds d.mu.
func (d *DagRef) removeEdgeLocked(upstream, downstream *TaskRef) {
	upstream.downstreams = slices.DeleteFunc(upstream.downstreams, func(task *TaskRef) bool {
		return task == downstream
	})
	downstream.upstreams = slices.DeleteFunc(downstream.upstreams, func(task *TaskRef) bool {
		return task == upstream
	})
	delete(d.edgeLabels, edgeKey{upstream: upstream.taskID, downstream: downstream.taskID})
}

// checkLoopReadsLocked panics if a task reads a task of a loop body the wrong way for where it
// sits. From outside the loop it reads every iteration, so its parameter has to be an XComSequence.
// From inside, or for a task in no loop, it reads one value, so the parameter cannot be one. The
// caller holds d.mu.
func (d *DagRef) checkLoopReadsLocked() {
	for _, task := range d.tasks {
		var readerLoop *LoopRef
		if task.group != nil {
			readerLoop = task.group.enclosingLoop()
		}
		for i, input := range task.inputs {
			// An expanded input has a source and no ref of its own. The method that adds the task
			// checks an expand over a loop body task, because an edge from the body to a task
			// outside the loop stops Loop before Register.
			if input.expand != nil {
				continue
			}
			if input.literal {
				continue
			}
			var producerLoop *LoopRef
			if input.ref.group != nil {
				producerLoop = input.ref.group.enclosingLoop()
			}
			outside := producerLoop != nil && producerLoop != readerLoop
			sequence := input.paramType == xcomSequenceType
			switch {
			case outside && !sequence:
				panic(fmt.Sprintf(
					"airflow.BundleRef.Register: task %q of Dag %q takes parameter %d from task "+
						"%q of loop %q, from outside the loop, so it reads every iteration of it; "+
						"declare the parameter as airflow.XComSequence, not %s",
					task.taskID, d.dagID, i+1, input.ref.taskID, producerLoop.group.groupID,
					input.paramType,
				))
			// A mapped task is read through an XComSequence wherever it sits: that is a reduce.
			case !outside && sequence && producerLoop != nil && !input.ref.mapped:
				panic(fmt.Sprintf(
					"airflow.BundleRef.Register: task %q of Dag %q takes parameter %d from task "+
						"%q, which is in the same loop %q, so it reads one iteration's result; "+
						"declare the parameter as %s, not airflow.XComSequence",
					task.taskID, d.dagID, i+1, input.ref.taskID, producerLoop.group.groupID,
					input.ref.resultType,
				))
			case !outside && sequence && !input.ref.mapped:
				panic(fmt.Sprintf(
					"airflow.BundleRef.Register: task %q of Dag %q takes parameter %d from task "+
						"%q, which is in no loop, as an airflow.XComSequence; an XComSequence "+
						"reads every iteration of a loop task from outside its loop, so declare "+
						"the parameter as %s",
					task.taskID, d.dagID, i+1, input.ref.taskID, input.ref.resultType,
				))
			}
		}
	}
}

// serialize returns the four fields that make a serialized task group a loop, as Python's
// serialize_task_group writes them.
func (l *LoopRef) serialize() map[string]any {
	return map[string]any{
		"max_iterations":   l.maxIterations,
		"has_until":        l.hasUntil,
		"terminal_task_id": l.terminal.taskID,
		"gate_task_id":     l.gate.taskID,
	}
}

func quoted(ids []string) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = strconv.Quote(id)
	}
	return out
}

// closedLoopMessage reports a task or group added to the body of loop after Loop closed it.
func closedLoopMessage(method, dagID string, loop *LoopRef) string {
	return fmt.Sprintf(
		"%s: Dag %q: task group %q is a loop, which TaskGroupRef.Loop has closed; add every "+
			"task and group of the loop's body before Loop",
		method, dagID, loop.group.groupID,
	)
}
