# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Per-run values for a task's pool, pool_slots, priority_weight and queue (AIP-117).

A Dag author binds one of these fields to a Dag param with ``dag.param()``, or to the run type with
``by_run_type()``. Each time a task instance's fields are written, the binding is resolved against
the Dag version the task instance is written from, and the ``task_instance_mutation_hook`` cluster
policy runs afterwards and has the last word.
"""

from __future__ import annotations

import contextlib
import itertools
import json
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

import attrs
import structlog
from sqlalchemy import select

from airflow.configuration import conf as airflow_conf
from airflow.models.dag import DagModel
from airflow.models.log import Log
from airflow.models.pool import Pool
from airflow.serialization.definitions.lookup import clamp_priority_weight
from airflow.serialization.definitions.notset import NOTSET, ArgNotSet
from airflow.serialization.definitions.param import SerializedParam
from airflow.task.priority_strategy import (
    get_weight_rule_from_priority_weight_strategy,
    validate_and_load_priority_weight_strategy,
)
from airflow.task.weight_rule import WeightRule
from airflow.utils.types import DagRunType

if TYPE_CHECKING:
    import datetime

    from sqlalchemy.orm import Session

    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.serialization.definitions.mappedoperator import Operator

log = structlog.get_logger(__name__)

# Runs the scheduler creates have nobody to return an error to.
LENIENT_RUN_TYPES = frozenset({DagRunType.SCHEDULED, DagRunType.ASSET_TRIGGERED})

FALLBACK_EVENT = "bound value fallback"


class SchedulingValueRejected(ValueError):
    """A bound value cannot be used for a run created by a request."""


@attrs.frozen
class _PoolInfo:
    slots: int
    team_name: str | None


@attrs.frozen
class BoundFieldSource:
    """
    Where a task instance's value of a bound field came from, worked out when it is read.

    ``source`` is ``param`` or ``run_type`` for the value the binding gives the run, ``fallback`` for
    the Dag version's default given instead of a conf value outside the param's bound,
    ``cluster_policy`` for a field whose binding a cluster policy replaced with a literal, and
    ``changed`` for a value that differs from what the binding gives now.
    """

    field: str
    source: str
    resolved_value: Any
    param: str | None = None


@attrs.frozen
class _ResolvedField:
    value: Any
    param: str | None = None
    fallback_reason: str | None = None


class RunSchedulingResolver:
    """
    Resolve the bound fields of the tasks of one run, against one Dag version.

    Built once per run and Dag version and reused for each task instance written from that version,
    so the cost grows with the number of tasks and not with the number of mapped task instances.

    :param conf: the run's conf.
    :param run_id: the run that the audit log event of a fallback is written for; ``None`` while the
        run is not created yet.
    """

    def __init__(
        self,
        *,
        dag: SerializedDAG,
        run_type: str,
        conf: Mapping[str, Any] | None,
        session: Session | None,
        run_id: str | None = None,
        logical_date: datetime.datetime | None = None,
    ) -> None:
        self.dag = dag
        self.run_type = str(run_type)
        self.conf = conf or {}
        self.session = session
        self.run_id = run_id
        self.logical_date = logical_date
        self._conf_overrides_params = airflow_conf.getboolean("core", "dag_run_conf_overrides_params")
        self._param_values: dict[str, tuple[Any, str | None]] = {}
        self._fields: dict[tuple[str, str], _ResolvedField] = {}
        self._task_values: dict[str, dict[str, Any]] = {}
        self._pools: dict[str, _PoolInfo] | None = None
        self._dag_team: str | None | ArgNotSet = NOTSET
        self._queue_to_coordinator: Mapping[str, str] | None = None

    def get_values(self, task: Operator) -> Mapping[str, Any]:
        """
        Return the fields of ``task`` whose value in this run differs from the serialized task's.

        ``priority_weight``, when present, is the final weight under the task's weight rule, summed
        over the resolved weights of its relatives, so a task without a binding can get one too.
        """
        if (values := self._task_values.get(task.task_id)) is not None:
            return values
        values = {}
        fallbacks = {}
        for field in task.scheduling_lookups:
            resolved = self._resolve_field(task, field)
            if resolved.fallback_reason is not None:
                fallbacks[field] = resolved
            if field != "priority_weight" and resolved.value != getattr(task, field):
                values[field] = resolved.value
        if fallbacks:
            self._record_fallbacks(task, fallbacks)
        if "priority_weight" in self.dag.scheduling_lookup_fields:
            if (weight := self._compute_weight(task)) is not None:
                values["priority_weight"] = weight
        self._task_values[task.task_id] = values
        return values

    def check(self, task: Operator, *, check_pools: bool = True) -> None:
        """
        Reject a bound value that would leave the task instance unable to run.

        :param check_pools: whether to check the pool and ``pool_slots`` against the pool table.
        :raises SchedulingValueRejected: for an unknown pool, a pool of another team, ``pool_slots``
            above the pool's slots, or a queue routed to a different coordinator than the task's
            default queue.
        """
        bound = {field: self._resolve_field(task, field).value for field in task.scheduling_lookups}
        if "queue" in bound and self._get_queue_coordinator(bound["queue"]) != self._get_queue_coordinator(
            task.queue
        ):
            raise self._build_rejection(
                task,
                "queue",
                bound["queue"],
                "queue routes to a different coordinator than the default queue",
            )
        if check_pools and ("pool" in bound or "pool_slots" in bound):
            pool = bound.get("pool", task.pool)
            info = self._find_pool(task, pool)
            if info is None:
                if "pool" in bound:
                    raise self._build_rejection(
                        task, "pool", pool, "pool does not exist or belongs to another team"
                    )
            elif 0 <= info.slots < (slots := bound.get("pool_slots", task.pool_slots)):
                raise self._build_rejection(task, "pool_slots", slots, f"more than the slots of {pool!r}")

    def get_bound_field_sources(self, task: Operator, stored: Mapping[str, Any]) -> list[BoundFieldSource]:
        """
        Return where each of the task's bound or policy-fixed values in ``stored`` came from.

        Unlike ``get_values()``, records no fallback and reads no table, so the API server can call it
        when it reads a task instance.

        :param stored: the task instance's ``pool``, ``pool_slots``, ``priority_weight`` and ``queue``.
            ``priority_weight`` is the final weight, so it is compared with the weight after the task's
            weight rule.
        """
        sources = []
        for field in sorted({*task.scheduling_lookups, *task.policy_fixed_fields}):
            if field not in stored:
                continue
            value: Any
            if field in task.scheduling_lookups:
                resolved = self._resolve_field(task, field)
                value = self._get_final_weight(task) if field == "priority_weight" else resolved.value
                if resolved.fallback_reason is not None:
                    source, param = "fallback", resolved.param
                else:
                    kind, arg = self._find_source(task, field)
                    source, param = kind, arg if kind == "param" else None
                changed_param = resolved.param
            else:
                value = self._get_final_weight(task) if field == "priority_weight" else getattr(task, field)
                source, param, changed_param = "cluster_policy", None, None
            if isinstance(value, ArgNotSet):
                # Only the stored weight can tell what a custom weight rule gave.
                value = stored[field]
            elif stored[field] != value:
                source, param = "changed", changed_param
            sources.append(BoundFieldSource(field=field, source=source, resolved_value=value, param=param))
        return sources

    def _find_source(self, task: Operator, field: str) -> tuple[str, Any]:
        """Return the binding source that gives the field its value, or the first one for a default."""
        lookup = task.scheduling_lookups[field]
        for kind, arg in lookup.sources:
            params = {}
            if kind == "param" and not isinstance(value := self._get_param_value(arg)[0], ArgNotSet):
                params[arg] = value
            single = attrs.evolve(lookup, sources=((kind, arg),), default=NOTSET)
            if not isinstance(single.resolve(field, params=params, run_type=self.run_type), ArgNotSet):
                return kind, arg
        return lookup.sources[0]

    def _get_final_weight(self, task: Operator) -> int | ArgNotSet:
        """Return the task's final weight, or ``NOTSET`` when only the stored weight can tell it."""
        # A custom weight rule needs a task instance to compute, and its plugin may be missing on the
        # API server, which loads Dags without it. Parsing rejects a custom rule next to a bound weight,
        # so only a policy-fixed weight gets here.
        try:
            weight = self._compute_weight(task)
        except ValueError:
            return NOTSET
        return NOTSET if weight is None else weight

    def _resolve_field(self, task: Operator, field: str) -> _ResolvedField:
        key = (task.task_id, field)
        if (resolved := self._fields.get(key)) is None:
            resolved = self._fields[key] = self._compute_field(task, field)
        return resolved

    def _compute_field(self, task: Operator, field: str) -> _ResolvedField:
        lookup = task.scheduling_lookups[field]
        params: dict[str, Any] = {}
        param: str | None = None
        reason: str | None = None
        for param in lookup.param_names:
            value, reason = self._get_param_value(param)
            if not isinstance(value, ArgNotSet):
                params[param] = value
        value = lookup.resolve(field, params=params, run_type=self.run_type)
        if isinstance(value, ArgNotSet):
            value = getattr(task, field)
            if reason is None and param in params and self._conf_overrides_params and param in self.conf:
                reason = f"{params[param]!r} cannot be used as {field}"
        return _ResolvedField(value=value, param=param, fallback_reason=reason)

    def _get_param_value(self, name: str) -> tuple[Any, str | None]:
        """Return the param's value in this run and Dag version, and why a conf value was not used."""
        if (cached := self._param_values.get(name)) is not None:
            return cached
        from_conf = self._conf_overrides_params and name in self.conf
        result: tuple[Any, str | None]
        if name not in self.dag.params:
            reason = f"param {name!r} is not declared in this Dag version" if from_conf else None
            result = (NOTSET, reason)
        elif not from_conf:
            result = (self.dag.params[name], None)
        else:
            param = self.dag.params.get_param(name)
            candidate = self.conf[name]
            # resolve() returns None for a value outside the schema, and a bound param never allows None.
            if SerializedParam(candidate, **param.schema).resolve() is None:
                reason = f"{candidate!r} is outside the bound of param {name!r} in this Dag version"
                result = (param.value, reason)
            else:
                result = (candidate, None)
        self._param_values[name] = result
        return result

    def _compute_weight(self, task: Operator) -> int | None:
        """Apply the task's weight rule to the resolved weights, or return ``None`` for a custom rule."""
        strategy = task.weight_rule
        if not hasattr(strategy, "get_weight"):
            strategy = validate_and_load_priority_weight_strategy(strategy)
        try:
            rule = get_weight_rule_from_priority_weight_strategy(type(strategy))
        except KeyError:
            # A custom strategy reads the serialized task. Parsing rejects it next to a bound weight.
            return None
        weight = self._get_declared_weight(task)
        if rule != WeightRule.ABSOLUTE:
            task_dict = self.dag.task_dict
            weight += sum(
                self._get_declared_weight(task_dict[task_id])
                for task_id in task.get_flat_relative_ids(upstream=rule == WeightRule.UPSTREAM)
            )
        return clamp_priority_weight(weight)

    def _get_declared_weight(self, task: Operator) -> int:
        if "priority_weight" in task.scheduling_lookups:
            return self._resolve_field(task, "priority_weight").value
        return task.priority_weight

    def _record_fallbacks(self, task: Operator, fallbacks: Mapping[str, _ResolvedField]) -> None:
        """Write the audit log event once per run, task and Dag version, for all of its fields."""
        dag_version_id = None if self.dag.dag_version_id is None else str(self.dag.dag_version_id)
        fields = [
            {
                "field": field,
                "param": resolved.param,
                "value": resolved.value,
                "reason": resolved.fallback_reason,
            }
            for field, resolved in fallbacks.items()
        ]
        log.warning(
            "bound value falls back to the default",
            dag_id=self.dag.dag_id,
            run_id=self.run_id,
            task_id=task.task_id,
            dag_version_id=dag_version_id,
            fields=fields,
        )
        if self.session is None or self.run_id is None:
            return
        if self._has_fallback_event(task.task_id, dag_version_id):
            return
        self.session.add(
            Log(
                event=FALLBACK_EVENT,
                dag_id=self.dag.dag_id,
                task_id=task.task_id,
                run_id=self.run_id,
                logical_date=self.logical_date,
                extra=json.dumps({"dag_version_id": dag_version_id, "fields": fields}),
            )
        )

    def _has_fallback_event(self, task_id: str, dag_version_id: str | None) -> bool:
        """Whether an earlier write of the run, in this transaction or before, already wrote the event."""
        if TYPE_CHECKING:
            assert self.session is not None
        pending = (
            row.extra
            for row in self.session.new
            if isinstance(row, Log) and row.event == FALLBACK_EVENT and row.run_id == self.run_id
            if row.dag_id == self.dag.dag_id and row.task_id == task_id
        )
        stored = self.session.scalars(
            select(Log.extra).where(
                Log.event == FALLBACK_EVENT,
                Log.dag_id == self.dag.dag_id,
                Log.run_id == self.run_id,
                Log.task_id == task_id,
            )
        )
        for extra in itertools.chain(pending, stored):
            with contextlib.suppress(ValueError, AttributeError):
                if extra and json.loads(extra).get("dag_version_id") == dag_version_id:
                    return True
        return False

    def _get_queue_coordinator(self, queue: str) -> str | None:
        """Return the ``[sdk] queue_to_coordinator`` entry of ``queue``; ``None`` is the Python coordinator."""
        if self._queue_to_coordinator is None:
            routes = airflow_conf.getjson("sdk", "queue_to_coordinator", fallback={})
            self._queue_to_coordinator = routes if isinstance(routes, dict) else {}
        return self._queue_to_coordinator.get(queue)

    def _get_pools(self) -> dict[str, _PoolInfo]:
        if self._pools is None:
            if self.session is None:
                self._pools = {}
            else:
                rows = self.session.execute(select(Pool.pool, Pool.slots, Pool.team_name))
                self._pools = {name: _PoolInfo(slots, team) for name, slots, team in rows}
        return self._pools

    def _get_dag_team(self, task: Operator, pool: str) -> str | None:
        if not isinstance(self._dag_team, ArgNotSet):
            return self._dag_team
        try:
            team = DagModel.get_team_name(self.dag.dag_id, session=self.session)
        except Exception as err:
            raise self._build_rejection(task, "pool", pool, "the Dag's team could not be looked up") from err
        self._dag_team = team
        return team

    def _find_pool(self, task: Operator, name: str) -> _PoolInfo | None:
        """Return the pool, if it exists and the scheduler's team rule lets this Dag use it."""
        info = self._get_pools().get(name)
        if info is None or info.team_name is None or not airflow_conf.getboolean("core", "multi_team"):
            return info
        return info if info.team_name == self._get_dag_team(task, name) else None

    def _build_rejection(
        self, task: Operator, field: str, value: Any, reason: str
    ) -> SchedulingValueRejected:
        log.info(
            "bound value rejected",
            dag_id=self.dag.dag_id,
            task_id=task.task_id,
            field=field,
            value=value,
            reason=reason,
        )
        # One message for every reason, so the response does not reveal which pools exist or
        # which belong to another team.
        return SchedulingValueRejected(
            f"{field}={value!r} cannot be used for task {task.task_id!r} in this run"
        )


def validate_run_scheduling(
    dag: SerializedDAG,
    *,
    run_type: DagRunType,
    conf: Mapping[str, Any] | None,
    session: Session,
    check_pools: bool = True,
) -> None:
    """
    Check the bound values a run created by a request would give its tasks, before it is written.

    A run the scheduler creates is not checked: its values are applied like literals.

    :param check_pools: ``False`` for ``dag.test()`` and ``airflow tasks test``, which run the
        task without the scheduler's pools; the param's bound still applies.
    :raises SchedulingValueRejected: for a value the task instance could not run with.
    """
    if run_type in LENIENT_RUN_TYPES or not dag.scheduling_lookup_fields:
        return
    resolver = RunSchedulingResolver(dag=dag, run_type=run_type, conf=conf, session=session)
    for task in dag.task_dict.values():
        if task.scheduling_lookups:
            resolver.check(task, check_pools=check_pools)


def has_bound_fields(dag: SerializedDAG) -> bool:
    """Whether a task of ``dag`` binds a field, or had its binding replaced by a cluster policy."""
    return bool(dag.scheduling_lookup_fields) or any(task.policy_fixed_fields for task in dag.tasks)
