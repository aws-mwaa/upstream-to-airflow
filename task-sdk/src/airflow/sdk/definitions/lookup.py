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
Take a task's scheduling fields from a value chosen when a run is created (AIP-117).

``pool``, ``pool_slots``, ``priority_weight`` and ``queue`` accept ``dag.param(name)`` or
``by_run_type(...)``. Both are kept on the task as the lookups below, next to the plain value a
run without conf would get, and the scheduler resolves them when it writes a task instance.
"""

from __future__ import annotations

import contextlib
import copy
from collections.abc import Iterator, Mapping, MutableMapping
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

import attrs

from airflow.sdk.api.datamodels._generated import DagRunType, WeightRule
from airflow.sdk.configuration import conf
from airflow.sdk.definitions._internal.abstractoperator import (
    DEFAULT_POOL_NAME,
    DEFAULT_POOL_SLOTS,
    DEFAULT_PRIORITY_WEIGHT,
    DEFAULT_QUEUE,
)
from airflow.sdk.definitions._internal.types import NOTSET, ArgNotSet, is_arg_set
from airflow.sdk.definitions.mappedoperator import MappedOperator
from airflow.sdk.definitions.param import DagParam, Param
from airflow.sdk.exceptions import ParamValidationError

if TYPE_CHECKING:
    from airflow.sdk.definitions.dag import DAG
    from airflow.sdk.types import Operator

__all__ = ["LOOKUP_FIELDS", "by_run_type"]

LOOKUP_FIELDS: dict[str, type] = {"pool": str, "pool_slots": int, "priority_weight": int, "queue": str}
_FIELD_DEFAULTS: dict[str, Any] = {
    "pool": DEFAULT_POOL_NAME,
    "pool_slots": DEFAULT_POOL_SLOTS,
    "priority_weight": DEFAULT_PRIORITY_WEIGHT,
    "queue": DEFAULT_QUEUE,
}
_RUN_TYPES = frozenset(run_type.value for run_type in DagRunType)
_COMBINING_KEYWORDS = ("anyOf", "oneOf", "allOf", "not")
# Each task a cluster policy assigned a scheduling field of, with those fields, keyed by id(task).
_policy_writes: ContextVar[dict[int, tuple[Operator, set[str]]] | None] = ContextVar(
    "_policy_writes", default=None
)
_BUILTIN_WEIGHT_RULES = (
    *(rule.value for rule in WeightRule),
    *(
        f"airflow.task.priority_strategy._{name}PriorityWeightStrategy"
        for name in ("Absolute", "Downstream", "Upstream")
    ),
)


def _is_int(value: Any) -> bool:
    # bool is an int subclass: a boolean param would otherwise become one pool slot.
    return isinstance(value, int) and not isinstance(value, bool)


def _is_usable(field: str, value: Any) -> bool:
    if LOOKUP_FIELDS[field] is str:
        return isinstance(value, str) and bool(value)
    return _is_int(value) and (field != "pool_slots" or value >= 1)


def _get_listed_values(schema: Mapping[str, Any]) -> list[Any] | None:
    if "enum" in schema:
        return list(schema["enum"])
    if "const" in schema:
        return [schema["const"]]
    return None


def _get_bound_error(field: str, schema: Mapping[str, Any]) -> str | None:
    """Return why ``schema`` does not limit ``field`` to values the Dag author listed, if it does not."""
    if LOOKUP_FIELDS[field] is int:
        bound = "a top-level enum of integers, or by type 'integer' with minimum and maximum"
    else:
        bound = "a top-level enum or const of strings"
    unbounded = (
        f"which must be bounded by {bound}, so that whoever triggers a run picks among values "
        "the Dag author listed"
    )
    type_ = schema.get("type")
    if (
        any(keyword in schema for keyword in _COMBINING_KEYWORDS)
        or isinstance(type_, list)
        or type_ == "null"
    ):
        return f"{unbounded}; anyOf, oneOf, allOf, not and nullable types are not accepted"
    choices = _get_listed_values(schema) if LOOKUP_FIELDS[field] is str else schema.get("enum")
    if choices is not None:
        if bad := [choice for choice in choices if not _is_usable(field, choice)]:
            return f"whose choices {bad} are not valid here"
        return None
    if (
        LOOKUP_FIELDS[field] is int
        and type_ == "integer"
        and _is_int(schema.get("minimum"))
        and _is_int(schema.get("maximum"))
    ):
        return None if _is_usable(field, schema["minimum"]) else "whose minimum is below 1"
    return unbounded


def _validate_queue_runtimes(where: str, queues: list[str], default: str) -> None:
    """Reject a bound queue that can send the task to a different coordinator than its default queue."""
    # A queue missing from the mapping runs on the Python coordinator.
    routes = conf.getjson("sdk", "queue_to_coordinator", fallback={})
    if others := sorted({queue for queue in queues if routes.get(queue) != routes.get(default)}):
        raise ValueError(
            f"{where}, whose queues {others} route to a different coordinator than the default "
            f"{default!r} under [sdk] queue_to_coordinator; bind only queues of the same coordinator"
        )


def is_builtin_weight_rule(weight_rule: Any) -> bool:
    """Whether ``weight_rule`` is absolute, downstream or upstream, in any form a task accepts."""
    if not isinstance(weight_rule, str):
        rule_type = weight_rule if isinstance(weight_rule, type) else type(weight_rule)
        weight_rule = f"{rule_type.__module__}.{rule_type.__qualname__}"
    return weight_rule in _BUILTIN_WEIGHT_RULES


@attrs.frozen
class ParamLookup:
    """
    What ``dag.param(name)`` becomes on a scheduling field.

    The scheduler reads the value from the run's params, after conf is merged and validated. It
    never calls ``DagParam.resolve()``, which reads the unvalidated ``dag_run.conf``.
    """

    name: str
    dag_id: str
    declared_default: Any = NOTSET
    """The default given to ``dag.param(name, default)``, which also became the param's default."""
    renames: tuple[tuple[str, str], ...] = ()
    """
    Values replaced after the param is read, as the Dag processor replaces a literal ``default_pool``
    with the team's default pool.
    """

    @classmethod
    def from_dag_param(cls, dag_param: DagParam) -> ParamLookup:
        default = dag_param._default
        # An ``@dag`` argument declared as ``Param(...)`` reaches dag.param() as that Param.
        if isinstance(default, Param):
            default = default.value
        return cls(name=dag_param._name, dag_id=dag_param.current_dag.dag_id, declared_default=default)

    def serialize(self) -> dict[str, Any]:
        """
        Encode for the serialized Dag; ``airflow.serialization.definitions.lookup`` decodes it.

        ``sources`` is a list so that later source kinds, or a chain of sources, need no format
        change.
        """
        encoded: dict[str, Any] = {"sources": [{"kind": "param", "name": self.name}]}
        if self.renames:
            encoded["renames"] = dict(self.renames)
        return encoded

    def rename_value(self, old: str, new: str) -> ParamLookup:
        return attrs.evolve(self, renames=(*self.renames, (old, new)))

    def _apply_renames(self, value: Any) -> Any:
        return dict(self.renames).get(value, value) if isinstance(value, str) else value

    def get_parse_time_value(self, field: str, dag: DAG | None) -> Any:
        """Return the value a run without conf gets, for code that reads the field during parsing."""
        if dag is not None and self.name in dag.params:
            value = dag.params.get_param(self.name).value
            if _is_usable(field, value):
                return self._apply_renames(value)
        return _FIELD_DEFAULTS[field]

    def get_possible_values(self, dag: DAG) -> list[Any]:
        """Return the values the param's bound lists; for a range of integers, none."""
        if self.name not in dag.params:
            return []
        listed = _get_listed_values(dag.params.get_param(self.name).schema or {}) or []
        return [self._apply_renames(value) for value in listed]

    def validate_for(self, field: str, task_id: str, dag: DAG) -> None:
        """Reject a param that can never resolve or that leaves the choice unbounded."""
        where = f"{field!r} of task {task_id!r} uses dag.param({self.name!r})"
        if self.dag_id != dag.dag_id:
            raise ValueError(f"{where} of Dag {self.dag_id!r}, but the task is in Dag {dag.dag_id!r}")
        if self.name not in dag.params:
            raise ValueError(f"{where}, which the Dag does not declare in params")
        param = dag.params.get_param(self.name)
        if not isinstance(self.declared_default, ArgNotSet) and param.value != self.declared_default:
            # Every dag.param(name, default) call replaces the param's default for the whole Dag,
            # and the scheduler only sees the last one.
            raise ValueError(
                f"{where} with default {self.declared_default!r}, but the param's default is now "
                f"{param.value!r}; a run without conf would not get the default written here"
            )
        if error := _get_bound_error(field, param.schema or {}):
            raise ValueError(f"{where}, {error}")
        if not is_arg_set(param.value):
            raise ValueError(f"{where}, which has no default; give it the value for runs without conf")
        try:
            param.resolve()
        except ParamValidationError as e:
            raise ValueError(
                f"{where}, whose default {param.value!r} fails the param's own schema: {e}"
            ) from None
        if not _is_usable(field, param.value):
            raise ValueError(f"{where}, whose default {param.value!r} is not valid here")
        if field == "queue":
            _validate_queue_runtimes(where, self.get_possible_values(dag), param.value)


@attrs.frozen
class RunTypeLookup:
    """What ``by_run_type()`` returns: the value for each listed run type, and for all the others."""

    mapping: tuple[tuple[str, Any], ...]
    default: Any

    def __repr__(self) -> str:
        values = "".join(f"{run_type}={value!r}, " for run_type, value in self.mapping)
        return f"by_run_type({values}default={self.default!r})"

    def rename_value(self, old: str, new: str) -> RunTypeLookup:
        return attrs.evolve(
            self,
            mapping=tuple((run_type, new if value == old else value) for run_type, value in self.mapping),
            default=new if self.default == old else self.default,
        )

    def serialize(self) -> dict[str, Any]:
        """Encode for the serialized Dag; ``airflow.serialization.definitions.lookup`` decodes it."""
        return {"sources": [{"kind": "run_type", "mapping": dict(self.mapping)}], "default": self.default}

    def get_parse_time_value(self, field: str, dag: DAG | None) -> Any:
        return self.default

    def get_possible_values(self, dag: DAG | None = None) -> list[Any]:
        return [*(value for _, value in self.mapping), self.default]

    def validate_for(self, field: str, task_id: str, dag: DAG | None = None) -> None:
        where = f"{field!r} of task {task_id!r} uses by_run_type()"
        if not _is_usable(field, self.default):
            raise ValueError(f"{where} with default {self.default!r}, which is not valid here")
        if bad := {run_type: value for run_type, value in self.mapping if not _is_usable(field, value)}:
            raise ValueError(f"{where} with {bad}, which is not valid here")
        if field == "queue":
            _validate_queue_runtimes(where, self.get_possible_values(), self.default)


def by_run_type(*, default: Any, **values: Any) -> RunTypeLookup:
    """
    Choose a task's ``pool``, ``pool_slots``, ``priority_weight`` or ``queue`` by the type of the run.

    .. code-block:: python

        MergeOperator(task_id="merge", pool=by_run_type(backfill="backfill_pool", default="etl_pool"))

    Reading the field while the Dag is parsed returns ``default``, so ``task_policy`` keeps seeing
    a plain value.

    :param values: the value for a run type, keyed by ``backfill``, ``scheduled``, ``manual``,
        ``operator_triggered``, ``asset_triggered`` or ``asset_materialization``.
    :param default: the value for every run type not in ``values``.
    """
    if not values:
        raise ValueError("by_run_type() needs at least one run type")
    if unknown := set(values) - _RUN_TYPES:
        raise ValueError(
            f"by_run_type() got unknown run types {sorted(unknown)}; expected some of {sorted(_RUN_TYPES)}"
        )
    return RunTypeLookup(mapping=tuple(values.items()), default=default)


def as_lookup(value: Any) -> ParamLookup | RunTypeLookup | None:
    """Return the lookup that a scheduling field's argument stands for, if it is one."""
    if isinstance(value, DagParam):
        return ParamLookup.from_dag_param(value)
    if isinstance(value, RunTypeLookup):
        return value
    return None


def split_lookup(field: str, value: Any, task_id: str) -> tuple[ParamLookup | RunTypeLookup | None, Any]:
    """
    Split a scheduling field's argument into its lookup, if it is one, and its parse-time value.

    A ``by_run_type()`` value is checked here. A ``dag.param()`` is checked in ``DAG.validate()``,
    once every param of the Dag is declared.
    """
    lookup = as_lookup(value)
    if lookup is None:
        return None, value
    if isinstance(lookup, RunTypeLookup):
        lookup.validate_for(field, task_id)
    dag = value.current_dag if isinstance(value, DagParam) else None
    return lookup, lookup.get_parse_time_value(field, dag)


def has_run_type_lookup(value: Any) -> bool:
    """Whether ``value`` is a ``by_run_type()``, or a dict, list, tuple or set that holds one."""
    if isinstance(value, RunTypeLookup):
        return True
    if isinstance(value, dict):
        return any(map(has_run_type_lookup, value.values()))
    if isinstance(value, (list, tuple, set, frozenset)):
        return any(map(has_run_type_lookup, value))
    return False


def validate_lookup_fields(kwargs: Mapping[str, Any], task_id: str, *, owner: str = "Task") -> None:
    """Reject ``by_run_type()`` given for an argument other than the four scheduling fields."""
    for name, value in kwargs.items():
        # @task(default_args=...) arrives here unmerged; its entries are checked once merged.
        if name in LOOKUP_FIELDS or name == "default_args":
            continue
        if has_run_type_lookup(value):
            raise ValueError(
                f"{owner} {task_id!r} passes by_run_type() as {name!r}, but it only sets pool, pool_slots, "
                f"priority_weight or queue; give {name!r} a plain value"
            )


def take_lookups(kwargs: MutableMapping[str, Any], task_id: str) -> dict[str, ParamLookup | RunTypeLookup]:
    """Replace the lookups among the scheduling fields of ``kwargs`` with their parse-time values."""
    validate_lookup_fields(kwargs, task_id)
    lookups = {}
    for field in LOOKUP_FIELDS:
        lookup, plain = split_lookup(field, kwargs.get(field), task_id)
        if lookup is not None:
            lookups[field] = lookup
            kwargs[field] = plain
    return lookups


def replace_lookups_with_plain_values(default_args: MutableMapping[str, Any], dag: DAG) -> None:
    """Replace each ``dag.param()`` or ``by_run_type()`` among the scheduling fields with its parse-time value."""
    for field in LOOKUP_FIELDS:
        if (lookup := as_lookup(default_args.get(field))) is not None:
            default_args[field] = lookup.get_parse_time_value(field, dag)


def note_policy_write(task: Operator, field: str) -> None:
    """Record an assignment to a scheduling field while ``apply_policy_writes()`` is active."""
    if (writes := _policy_writes.get()) is not None:
        writes.setdefault(id(task), (task, set()))[1].add(field)


def _snapshot_partial_kwargs(dag: DAG) -> list[tuple[MappedOperator, dict[str, Any]]]:
    return [
        (task, {field: task.partial_kwargs.get(field, NOTSET) for field in LOOKUP_FIELDS})
        for task in dag.tasks
        if isinstance(task, MappedOperator)
    ]


@contextlib.contextmanager
def apply_policy_writes(dag: DAG) -> Iterator[None]:
    """
    Let a cluster policy's assignment to a bound field of a task in ``dag`` replace the binding.

    The field becomes a literal holding the policy's value, as if the Dag author had written it.
    Every assignment through the task's attribute counts, also one of the value the field already
    holds. A write to a mapped task's ``partial_kwargs`` (an item, or the whole dict) counts only
    when it changes the field's value or adds or removes its key, since a same-value write there
    cannot be seen. Reading the field leaves the binding in place. The fields replaced are kept in
    ``policy_fixed_fields``, so the UI can show them as set by cluster policy.
    """
    snapshot = _snapshot_partial_kwargs(dag)
    writes: dict[int, tuple[Operator, set[str]]] = {}
    token = _policy_writes.set(writes)
    try:
        yield
    finally:
        _policy_writes.reset(token)
    for mapped, before in snapshot:
        if changed := {
            field for field, value in before.items() if mapped.partial_kwargs.get(field, NOTSET) != value
        }:
            writes.setdefault(id(mapped), (mapped, set()))[1].update(changed)
    for task, fields in writes.values():
        for field in fields:
            if as_lookup(value := getattr(task, field)) is not None:
                raise ValueError(
                    f"A cluster policy set {field!r} of task {task.task_id!r} to {value!r}; a policy can "
                    "only set a plain value, so bind the field in the Dag file instead"
                )
        if fixed := {field for field in fields if task.scheduling_lookups.pop(field, None) is not None}:
            task.policy_fixed_fields = sorted({*task.policy_fixed_fields, *fixed})


def deepcopy_default_args(default_args: Any) -> Any:
    """
    Deep-copy a TaskGroup's ``default_args`` without copying a ``dag.param()`` on a scheduling field.

    A ``DagParam`` holds its Dag, so copying it would copy the whole Dag and every task in it.
    """
    memo = {}
    if isinstance(default_args, Mapping):
        memo = {
            id(value): value
            for field in LOOKUP_FIELDS
            if isinstance(value := default_args.get(field), DagParam)
        }
    return copy.deepcopy(default_args, memo)
