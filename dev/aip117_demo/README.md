<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [AIP-117 proof of concept: demo](#aip-117-proof-of-concept-demo)
  - [What this branch implements](#what-this-branch-implements)
  - [Where `dag.param()` differs on these fields](#where-dagparam-differs-on-these-fields)
  - [Not in this branch](#not-in-this-branch)
  - [Known gaps](#known-gaps)
  - [Running the demo](#running-the-demo)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# AIP-117 proof of concept: demo

[AIP-117: Per-Run Task Field Values](https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/446071748)
lets a Dag author bind a task's `pool`, `pool_slots`, `priority_weight` or `queue` to a bounded
Dag param or to the run type. Whoever triggers a run picks among the values the author listed, and
backfills can get their own pool without anyone passing a value.

## What this branch implements

Binding only: no DB migration, no new request field, no new permission, and nothing new stored on
the run or the task instance. The task API response gains `bindings` and the task instance API
response gains `bound_fields`; the Execution API is unchanged. The trigger and backfill forms note
under a bound param what it sets, such as "Sets `pool` for 18 tasks", counted from the task API. The
task page lists each binding, and the task instance and mapped task instance pages show each bound
field's value with its binding and a note of where the value came from. The mapped task instance
page reads these fields from a task instance of the run instead of the serialized task. The docs for
params, pools, Dag runs and cluster policies describe bindings.

- The four fields accept the existing `dag.param(name)` or the new `by_run_type(**values, default=...)`
  from `airflow.sdk`, in task arguments, `@task(...)`, `.partial()`, `@dag` function arguments,
  TaskGroup `default_args` and Dag `default_args`. There is no new class in the public API.

  ```python
  with DAG(
      "regional_sync",
      params={"warehouse_pool": Param("wh_small", enum=["wh_small", "wh_large"])},
  ) as dag:
      dag.default_args["pool"] = dag.param("warehouse_pool")  # tasks created after this line
      load = LoadOperator(task_id="load")
      merge = MergeOperator(task_id="merge", pool=by_run_type(backfill="backfill_pool", default="etl_pool"))
      fan = FanOperator.partial(task_id="fan", pool=dag.param("warehouse_pool")).expand(x=[1, 2, 3])


  @dag(schedule="@daily")
  def nightly_sync(warehouse_pool=Param("wh_small", enum=["wh_small", "wh_large"])):
      LoadOperator(task_id="load", pool=warehouse_pool)
  ```

- The Dag processor rejects:
  - a `dag.param()` whose param the Dag does not declare, belongs to another Dag, has no default,
    has a default outside its own schema or not valid for the field, or has no bound. For `pool`
    and `queue` the bound is a top-level `enum` or `const` of strings; for `pool_slots` and
    `priority_weight` a top-level `enum` of integers, or type `integer` with `minimum` and
    `maximum`. `anyOf`, `oneOf`, `allOf`, `not` and nullable types are not accepted;
  - two `dag.param(name, default)` calls on one param with different defaults;
  - a `by_run_type()` with an unknown run type, without `default=`, with a value of the wrong
    type, or on any argument other than the four fields;
  - a bound `priority_weight` in a Dag where any task uses a custom weight strategy;
  - a bound `queue` with a value whose `[sdk] queue_to_coordinator` entry differs from the
    default queue's.

  Reading `task.pool` while parsing gives the default, so `task_policy` sees a plain value, and
  `dag.params["x"]` still gives the param's default.
- A run created by a request (UI, REST, CLI, `TriggerDagRunOperator`, backfill, asset
  materialization) is rejected when a bound field's value, its default included, names a pool that
  does not exist or belongs to another team, asks for more `pool_slots` than the pool has, or is a
  queue whose `[sdk] queue_to_coordinator` entry differs from the default queue's (so the API server
  needs that option as well as the Dag processor). The
  trigger, Execution API and asset materialization routes return a 400. The backfill and backfill
  dry-run routes return a 422, as for any invalid backfill conf, and store no backfill. The CLI
  prints the error and exits with 1. The team lookup fails closed. `dag.test()` and
  `airflow tasks test` skip the pool checks, since they do not wait for pool slots; the param's
  bound and the queue check still apply. Scheduled and asset-triggered runs are not
  checked: a task instance in a missing pool waits, as with a literal pool.
- In a team's bundle, a bound `default_pool` becomes the team's default pool, as a literal does.
- A `task_policy` or `dag_policy` that assigns a bound field replaces the binding: the field becomes
  a literal holding the policy's value, for every task instance on every write path. Any assignment
  through the task attribute (`task.pool = ...`) counts, also one of the value the field already
  has. For a mapped task, a write to `task.partial_kwargs` (an item, or the whole dict) counts when
  it changes the field's value or adds or removes its key; a same-value write there is not detected
  and keeps the binding. A policy that only reads the field keeps the binding. The team default pool
  rename runs before the policies, so it is not a policy write. The serialized task lists such
  fields in `policy_fixed_fields`, and the task API and task page show them as fixed by cluster
  policy instead of a binding.
- On a worker, a bound queue takes the task instance's queue. A bound pool, pool_slots and
  priority_weight read as the param's default or `by_run_type()`'s default, whatever the run's conf
  or run type, so operator code that reads them sees that default and not the run's value. The
  run's values are on the task instance row, where the scheduler and executor use them and the UI
  and REST API show them; the Execution API does not send them, so task code cannot read them.
  `task.scheduling_lookups` is empty on the worker, and `dag.default_args` and TaskGroup
  `default_args` hold no binding object.
- Values are written whenever a task instance's fields are: creation (both the bulk insert path and
  the mutation hook path), mapped expansion (literal and upstream-driven), clear (including a
  backfill that reprocesses an existing run, which gets the backfill's run type and conf first),
  retry and a loop pass. They are resolved once per run and Dag version, so mapped task instances
  reuse them. `task_instance_mutation_hook` runs last. With `[core] dag_run_conf_overrides_params = False`,
  every run gets the defaults.
- A backfill that reprocesses an existing run (reprocess behavior `failed` or `completed`) first
  checks the run with the run type and conf the update gives it: `backfill`, and the backfill's conf
  when it has one, otherwise the run's own conf. The bound values are checked as for a new run, on the
  Dag version the clear writes the task instances from: the latest with `run_on_latest_version` or
  for a run without a Dag version of its own, otherwise the run's own. The run's conf is not
  validated against the Dag's params: a value the param no longer allows gives the default, as in
  a clear by hand, and a Dag without bindings is not checked at all. A run whose own Dag version
  cannot be loaded is not checked either, because the clear leaves its task instances' values as
  they are. A run that fails is not updated or cleared: it keeps its run type, conf, state and
  task instances, and the backfill lists it with the exception reason `invalid for backfill`,
  shown in the UI as "Bound task values not valid for a backfill run". The error itself goes to the log of the API server or
  CLI that creates the backfill. The API and CLI dry runs and the backfill form's run count leave
  such a run out. A partitioned backfill creates a new run next to the existing one, so it has no
  such check.
- A bound `priority_weight` counts as the task's declared weight, and its `weight_rule` applies
  as usual: `downstream` and `upstream` sums include the resolved value, so related tasks
  without a binding change weight too. A binding whose default equals the old literal changes no
  weight until a run picks another value.
- A binding is resolved against the Dag version the task instance is written from. A conf value
  outside that version's bound gives the task instance the version's default, and one audit log
  event `bound value fallback` is written per run, task and Dag version, with the Dag version and
  each field's param, value used and reason in `extra`.
- The two endpoints that return a single task instance (by task ID, and by task ID and map index)
  return `bound_fields`: one entry per field the task binds or a cluster policy fixed, with
  `field`, `source`, `param` and `resolved_value`. The API server works it out when the task
  instance is read: it resolves the binding against the run's conf, the run's type and the task
  instance's Dag version, and compares the result with the stored value. That costs at most one
  load of that Dag version. Nothing is stored and no audit event is written. List, batch, mapped
  list, clear and patch responses, and other endpoints that embed a task instance, do not compute
  it and return `bound_fields: null`, so that "not computed" differs from the empty list a single
  task instance without bound fields gets. `source` is:
  - `param` or `run_type`: the stored value is what the binding gives the run. A param's default
    counts as `param`, a `by_run_type()` default as `run_type`;
  - `fallback`: the run's conf value is outside the bound of the task instance's Dag version, so
    the task instance has that version's default;
  - `cluster_policy`: a policy replaced the binding with a literal;
  - `changed`: the stored value differs from what the binding gives now. Either
    `task_instance_mutation_hook` changed it, or it was written under an earlier Dag version; the
    two cannot be told apart.

  `resolved_value` is what the binding gives now, for `priority_weight` the weight after the
  weight rule. The list is empty for a task without bindings and for a task instance whose Dag
  version is missing or cannot be loaded. The task instance page shows the source under each bound
  value for the latest try, as "From param warehouse_pool", "By run type", "Default: the run's
  value is outside this Dag version's bound", "Fixed by cluster policy" or "Changed after it was
  set: by task_instance_mutation_hook or under an earlier Dag version". The mapped task instance
  page reads the values of the run's first mapped task instance from the mapped list, then gets
  that task instance on its own for the note.
- A bound field serializes as a list of sources (plus the default for `by_run_type()`), decoded
  on the server through an allowlist. A binding in Dag or TaskGroup `default_args` is replaced
  by its plain default once the Dag is validated. A Dag without bindings serializes as before.

## Where `dag.param()` differs on these fields

- On a templated field, `dag.param("x")` is resolved on the worker by `DagParam.resolve()`, which
  reads `dag_run.conf` as sent. On these four fields the server reads the run's Dag-level params
  after conf is merged and validated. The two give different values when a newer Dag version
  narrows the param's `enum` (the bound field falls back to the default, the templated field still
  gets the conf value) and when `[core] dag_run_conf_overrides_params` is `False` (the bound field
  gets the default, `DagParam.resolve()` still reads conf).
- Only the Dag-level param counts. A task-level `params={"x": ...}` does not change these fields.
- The param needs a default: it is the value of scheduled runs and of runs without conf.
- `dag.param()` needs the Dag object, so it cannot go in the `default_args` passed to `DAG(...)` or
  `@dag(...)`. Set `dag.default_args["pool"]` inside the `with` block; it applies to tasks created
  after that line. `by_run_type()` works in both places.
- In an `@dag` function the arguments are already param references, so `pool=warehouse_pool`
  works. The bound goes on the argument, as `warehouse_pool=Param("wh_small", enum=[...])`. An
  argument with a plain default is an unbounded param and is rejected, unless `params=` declares a
  bound for the same name; the argument's default then replaces the one in `params`.
- `dag.param("x", default)` writes `default` into the Dag's param, for every task and for the
  trigger form. Two calls with different defaults are rejected for these fields, because a run
  without conf can only get one of them.

## Not in this branch

- The mapped task instance page shows the values and the source note of the run's first mapped
  task instance. A `task_instance_mutation_hook` that gives map indexes different values is not
  reflected there.
- The task instance page shows no source note for an earlier try or a history view: `bound_fields`
  describes the task instance's current values only.

Found while building it:

- The non-existent pool Dag warning never appears in a running deployment: the Dag processor
  builds its `DagBag` without `known_pools` (apache/airflow#78007, fixed separately). The
  serialized binding lists every pool it can give after renames
  (`SerializedLookup.get_possible_values`); adding those to the warning waits for that fix. A
  request for a missing pool is still rejected.
- The fallback event has no `map_index`, `try_number` or task instance ID. There is one event
  per run, task and Dag version, not one per mapped task instance or per write.
- The queue check compares `[sdk] queue_to_coordinator` entries, so two coordinators of one
  language (`jdk-11` and `jdk-17`) are different coordinators and cannot share a binding.
- On a bundle without versions, the scheduler moves the unfinished task instances of a run to the
  latest Dag version without writing their fields again. A task instance written before an `enum`
  was narrowed keeps its value, as with a literal, although the AIP says a task instance never gets
  a value outside the bound of the version it runs. The unmapped task instance that becomes map
  index 0 likewise keeps the values it was created with. A test pins this behaviour. The task
  instance API reports such a value as `changed`.
- After a Dag version fallback the task instance is scheduled with the new version's default, but
  the task then fails on the worker with `ParamValidationError`: as on `main`, the task runner
  validates the run's conf against the params of the Dag version it runs. The fallback decides
  which pool, queue and weight the task instance waits with; it does not make the conf valid for
  the task. The same holds for a run that a backfill reprocesses with its own conf.
- For a `priority_weight` that a cluster policy fixed on a task with a custom weight strategy, the
  API server cannot compute the weight, so `resolved_value` is the stored weight and a later change
  by `task_instance_mutation_hook` is not reported as `changed`.
- A literal list such as `.expand(pool=["a", "b"])` is rejected as unmappable, as on `main`; a
  `dag.param()` or `by_run_type()` given to `.expand()` or `.expand_kwargs()` is rejected with a
  message that says to pass it to `.partial()`.
- A plain value passed when calling an `@dag` function, as in `regional_sync(warehouse_pool="wh_large")`,
  replaces the argument's `Param` and its bound, as it does on `main`, so the binding is rejected as
  unbounded unless `params=` declares the bound.
- On the mutation hook creation path, each task instance still computes the serialized task's
  weight before the per-run weight replaces it. The result is right; it only costs time.
- The asset materialization route turns a rejected value into a 400 but has no test.

The AIP's future work (trigger-time overrides, Variables as a source, one param for several fields,
values per map index, custom weight strategies with a bound `priority_weight`) is not here either.

## Known gaps

- A cluster policy that writes a mapped task's `partial_kwargs` with the value already there is
  not seen as a policy write. While policies run, `partial_kwargs` holds the binding's default, so
  `task.partial_kwargs["pool"] = "wh_small"` on a task whose bound param defaults to `wh_small`
  keeps the binding, and a run that asks for `wh_large` still gets it. Assigning the task
  attribute (`task.pool = "wh_small"`) always counts, also on a mapped task.
- `dag.test()` runs each task in process without the worker's step. Task code there sees what a
  worker never does: `task.scheduling_lookups` still holds the binding objects, and a bound queue
  reads as the Dag file default instead of the task instance's queue.

## Running the demo

```bash
mkdir -p files/dags && cp dev/aip117_demo/dags/*.py files/dags/
breeze start-airflow
# in another terminal, once the API server is up on http://localhost:28080 (admin / admin)
# and the Dags are parsed:
./dev/aip117_demo/demo.sh setup          # pools wh_small, wh_large, etl_pool, backfill_pool; unpauses the Dags
```

| Step | Command | What to show |
| --- | --- | --- |
| Capacity at trigger time | Trigger `aip117_regional_sync` from the UI | The `warehouse_pool` dropdown comes from the enum param, with the note "Sets `pool` for 18 tasks" under it. The tasks get their pool from `dag.default_args["pool"]`, set inside the `with` block |
| What a task binds | `demo.sh bindings`, or open a task's page | The task API's `bindings`: the source, the param or run types, and the values a binding can give |
| What a task instance got | Open a task instance of the run; for `fan`, its mapped task instance summary | The Pool row shows the run's pool with `dag.param("warehouse_pool"): wh_small, wh_large, wh_xlarge` under it, then "From param warehouse_pool". `demo.sh sources` prints the same from the single task instance endpoint's `bound_fields` |
| | `demo.sh trigger-small`, then `trigger-large` | Pools page: `wh_small` runs 2 of 18, `wh_large` runs 16 |
| Bounded choice | `demo.sh trigger-bad-conf` | A value outside the enum is a 400, like any invalid conf |
| Unknown pool | `demo.sh trigger-xlarge` | `wh_xlarge` is in the enum, but `setup` did not create it: 400 `pool='wh_xlarge' cannot be used for task 'us_east.load_orders' in this run`, and no run is created |
| `@dag` function | Trigger `aip117_decorated` from the UI, or `demo.sh trigger-decorated`; then `demo.sh tis aip117_decorated` | The argument's `Param(...)` is the dropdown; `load` runs in `wh_large` |
| Mapped tasks | `demo.sh trigger-fan`, then `demo.sh tis aip117_fan_out` | All three mapped task instances of `fan` use `wh_large` |
| Backfill isolation | `demo.sh backfill`, then `demo.sh pools-by-run` | Backfill runs use `backfill_pool`, the scheduled run `etl_pool` |
| Reprocessed run | See [Reprocessed backfill run](#reprocessed-backfill-run) | |
| Priority through `weight_rule` | `demo.sh trigger-priority`, `demo.sh trigger-priority 100`, then `demo.sh weights` | Only `load` binds `priority_weight`. Without conf: `extract=3 transform=2 load=1`, the same as with no binding. With 100: `extract=102 transform=101 load=100`, because the downstream rule adds `load`'s weight to its upstream tasks |
| Dag version fallback | See [Dag version fallback](#dag-version-fallback) | |
| Policy replaces a binding | See [Cluster policy](#cluster-policy) | |
| Parse-time checks | See [Parse-time checks](#parse-time-checks) | |

`demo.sh` reads `AIRFLOW_API` (default `http://localhost:28080`) and `AIRFLOW_TOKEN` (default: a
token for `admin` / `admin`).

### Reprocessed backfill run

`aip117_backfill_slots` binds `pool` to `warehouse_pool` and `pool_slots` to
`by_run_type(backfill=4, default=1)`. `wh_small` has 2 slots.

1. `demo.sh trigger-slots` creates a manual run three days back with `warehouse_pool=wh_small`.
   Wait until it has succeeded.
2. `demo.sh backfill-reprocess` starts a backfill over that date with reprocess behavior
   `completed` and no conf. `demo.sh backfill-runs` lists the manual run's date with
   `invalid for backfill` and no run: as a backfill run it would ask for 4 slots of `wh_small`.
   The other two dates get backfill runs in `wh_large`. `demo.sh tis aip117_backfill_slots` still
   shows the manual run in `wh_small` with 1 slot.
3. Once that backfill has finished, `demo.sh backfill-reprocess wh_large` gives the backfill a
   conf. `demo.sh backfill-runs` now lists all three dates with a run, and the manual run has
   become a backfill run in `wh_large` with 4 slots.

### Dag version fallback

1. `demo.sh trigger-fallback` starts a run of `aip117_version_fallback` with
   `warehouse_pool=wh_large`. Once `load` has succeeded, `demo.sh tis aip117_version_fallback`
   shows `pool=wh_large` on `v1`.
2. In `files/dags/aip117_version_fallback.py`, change `enum=["wh_small", "wh_large"]` to
   `enum=["wh_small"]`. Wait until the Dag processor parses the file again and the Dag page lists
   version 2.
3. `demo.sh clear-on-latest` clears `load` in that run onto the latest Dag version. Without
   `run_on_latest_version` the clear would stay on version 1 and keep `wh_large`.
4. `demo.sh tis aip117_version_fallback` shows `pool=wh_small` on `v2`: the run's conf is outside
   the new bound, so the task instance got the new version's default. The task instance page notes
   "Default: the run's value is outside this Dag version's bound" under the pool, and
   `demo.sh sources aip117_version_fallback load` prints source `fallback` for it.
5. `demo.sh fallback-events` lists the audit log event through
   `GET /api/v2/eventLogs?event=bound value fallback`, with `extra`
   `{"dag_version_id": "...", "fields": [{"field": "pool", "param": "warehouse_pool", "value": "wh_small", "reason": "'wh_large' is outside the bound of param 'warehouse_pool' in this Dag version"}]}`.
   The Audit Log page in the UI lists it too.

6. `load` then fails on the worker with `ParamValidationError`: the task runner validates the run's
   conf against the params of the Dag version it runs, and `wh_large` is no longer in the enum.

Restore the enum once `load` has finished; the file then becomes a third version that accepts
`wh_large` again. If it is restored while `load` still waits for a slot, the scheduler moves the
task instance to that version without writing its fields again: it runs in `wh_small`, succeeds,
and its note reads "Changed after it was set".

### Cluster policy

`dev/aip117_demo/policy/airflow_local_settings.py` assigns `pool = "wh_small"` to `load` of
`aip117_decorated` and to `us_west.load_orders` of `aip117_regional_sync`, and writes `partial_kwargs["pool"] = "etl_pool"` on the mapped task `fan` of
`aip117_fan_out`. All three bind `pool` to `warehouse_pool`. The write to `fan` uses a pool other than
the param default: `partial_kwargs` already holds the default (`wh_small`) while policies run, so
writing `wh_small` there changes nothing and keeps the binding. Put the policy on the `PYTHONPATH`
of every component before `breeze start-airflow`:

```bash
mkdir -p files/aip117_policy files/airflow-breeze-config
cp dev/aip117_demo/policy/airflow_local_settings.py files/aip117_policy/
echo 'export PYTHONPATH=/files/aip117_policy${PYTHONPATH:+:$PYTHONPATH}' >> files/airflow-breeze-config/init.sh
```

1. `demo.sh bindings aip117_decorated` lists `load pool fixed by cluster policy`, and the task page
   shows "Fixed by cluster policy" for `pool`.
2. The trigger form of `aip117_decorated` has no note under `warehouse_pool`.
3. `demo.sh trigger-decorated`, then `demo.sh tis aip117_decorated`: `load` runs in `wh_small`
   although the run asked for `wh_large`. Its task instance page shows "Fixed by cluster policy"
   under the pool, and `demo.sh sources aip117_decorated load` prints source `cluster_policy`.
4. `demo.sh bindings aip117_fan_out` lists `fan pool fixed by cluster policy` too. After
   `demo.sh trigger-fan`, `demo.sh tis aip117_fan_out` shows all three mapped task instances in
   `etl_pool`, and `demo.sh sources aip117_fan_out fan 0` prints source `cluster_policy`.
5. The trigger form of `aip117_regional_sync` says "Sets `pool` for 17 tasks" under
   `warehouse_pool`: the note counts the tasks whose binding is still in place, not
   `us_west.load_orders`. The trigger form of `aip117_fan_out` has no note, as in step 2.

Without breeze, `dev/aip117_demo/check_policy.py` parses the demo Dags with this policy and prints
what the task API reports.

### Parse-time checks

```bash
cp dev/aip117_demo/rejected/*.py files/dags/
```

The Dag processor keeps one import error per file, so each rejected Dag has a file of its own:

| File | Import error |
| --- | --- |
| `unbounded_param.py` | `'pool' of task 't' uses dag.param('pool'), which must be bounded by a top-level enum or const of strings, ...` |
| `no_default.py` | `'pool' of task 't' uses dag.param('warehouse_pool'), which has no default; give it the value for runs without conf` |
| `by_run_type_on_retries.py` | `Task 't' passes by_run_type() as 'retries', but it only sets pool, pool_slots, priority_weight or queue; ...` |
| `custom_weight_strategy.py` | `Task 'urgent' binds priority_weight, but task 'report' uses the custom weight strategy 'my_company.weights.ByDeadline', ...` |
| `mixed_queue_runtimes.py` | `'queue' of task 't' uses dag.param('worker_queue'), whose queues ['java'] route to a different coordinator than the default 'default' under [sdk] queue_to_coordinator; ...` |

`mixed_queue_runtimes.py` parses unless `[sdk] queue_to_coordinator` routes `java` to a
coordinator. Every component checks that each entry of that option names a key of
`[sdk] coordinators`, so set both before `breeze start-airflow`, for example in
`files/airflow-breeze-config/environment_variables.env`. This one was only checked outside breeze:

```bash
AIRFLOW__SDK__COORDINATORS='{"jdk-17": {"classpath": "airflow.sdk.coordinators.java.JavaCoordinator"}}'
AIRFLOW__SDK__QUEUE_TO_COORDINATOR='{"java": "jdk-17"}'
```
