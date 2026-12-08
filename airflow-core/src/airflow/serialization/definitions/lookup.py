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
"""Server-side form of a task field bound with ``dag.param()`` or ``by_run_type()`` (AIP-117)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

import attrs

from airflow.serialization.definitions.notset import NOTSET, ArgNotSet

if TYPE_CHECKING:
    from airflow.serialization.definitions.dag import SerializedDAG

LOOKUP_FIELDS: dict[str, type] = {"pool": str, "pool_slots": int, "priority_weight": int, "queue": str}

# priority_weight is written to an INTEGER column.
_DB_SAFE_MINIMUM = -2147483648
_DB_SAFE_MAXIMUM = 2147483647


def clamp_priority_weight(value: int) -> int:
    return max(_DB_SAFE_MINIMUM, min(_DB_SAFE_MAXIMUM, value))


def coerce_field_value(field: str, value: Any) -> Any:
    """Return ``value`` if it is usable for ``field``, else ``NOTSET``."""
    if LOOKUP_FIELDS[field] is str:
        return value if isinstance(value, str) and value else NOTSET
    # JSON conf can send 4.0, which the param's schema accepts as the integer 4.
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    # bool is an int subclass: a boolean param would otherwise become one pool slot.
    if not isinstance(value, int) or isinstance(value, bool):
        return NOTSET
    if field == "pool_slots" and value < 1:
        return NOTSET
    if field == "priority_weight":
        return clamp_priority_weight(value)
    return value


@attrs.frozen
class SerializedLookup:
    """
    A bound field, decoded so the scheduler and API server can resolve it without importing Dag code.

    ``sources`` holds ``("param", name)`` or ``("run_type", {run_type: value})`` pairs, tried in
    order. ``renames`` replaces a value found there, as the Dag processor replaces ``default_pool``
    with a team's default pool. The encoded form is written by ``airflow.sdk.definitions.lookup``.
    """

    sources: tuple[tuple[str, Any], ...]
    default: Any = NOTSET
    renames: Mapping[str, str] = attrs.field(factory=dict)

    @property
    def param_names(self) -> list[str]:
        return [arg for kind, arg in self.sources if kind == "param"]

    def resolve(self, field: str, *, params: Mapping[str, Any] | None, run_type: str) -> Any:
        """
        Return the run's value for ``field``, or ``NOTSET`` to keep the serialized task's value.

        :param params: the value of each param, already checked against the Dag version's param.
        """
        value: Any = NOTSET
        for kind, arg in self.sources:
            if kind == "param":
                value = params.get(arg, NOTSET) if params is not None else NOTSET
            elif kind == "run_type":
                value = arg.get(run_type, NOTSET)
            if not isinstance(value, ArgNotSet):
                break
        if isinstance(value, str):
            value = self.renames.get(value, value)
        if not isinstance(value, ArgNotSet):
            value = coerce_field_value(field, value)
        if isinstance(value, ArgNotSet) and not isinstance(self.default, ArgNotSet):
            value = coerce_field_value(field, self.default)
        return value

    def get_possible_values(self, field: str, dag: SerializedDAG) -> list[Any]:
        """
        Return every value the binding can give ``field`` in this Dag version, after renames.

        A param gives its enum or const choices and its default. Parsing requires one of those for a
        bound pool or queue, so the list is complete for them; an integer range gives only its default.
        Reads the serialized Dag only, never Dag code.
        """
        candidates: list[Any] = []
        for kind, arg in self.sources:
            if kind == "run_type":
                candidates.extend(arg.values())
            elif arg in dag.params:
                param = dag.params.get_param(arg)
                schema = param.schema or {}
                candidates.extend(schema.get("enum", [schema["const"]] if "const" in schema else []))
                candidates.append(param.value)
        if not isinstance(self.default, ArgNotSet):
            candidates.append(self.default)
        values: list[Any] = []
        for candidate in candidates:
            renamed = self.renames.get(candidate, candidate) if isinstance(candidate, str) else candidate
            value = coerce_field_value(field, renamed)
            if not isinstance(value, ArgNotSet) and value not in values:
                values.append(value)
        return values


def decode_lookup(data: Mapping[str, Any]) -> SerializedLookup:
    """
    Decode through an allowlist of source kinds, so a serialized Dag cannot name a class to load.

    :raises ValueError: for an unknown source kind or a malformed entry.
    """
    sources: list[tuple[str, Any]] = []
    for source in data["sources"]:
        kind = source.get("kind")
        if kind == "param":
            if not isinstance(source.get("name"), str):
                raise ValueError(f"Malformed 'param' binding source {source!r}")
            sources.append(("param", source["name"]))
        elif kind == "run_type":
            if not isinstance(source.get("mapping"), dict):
                raise ValueError(f"Malformed 'run_type' binding source {source!r}")
            sources.append(("run_type", dict(source["mapping"])))
        else:
            raise ValueError(f"Unknown binding source kind {kind!r}")
    if not sources:
        raise ValueError("A bound field needs at least one source")
    renames = data.get("renames", {})
    if not isinstance(renames, dict) or not all(
        isinstance(key, str) and isinstance(value, str) for key, value in renames.items()
    ):
        raise ValueError(f"Malformed binding renames {renames!r}")
    return SerializedLookup(sources=tuple(sources), default=data.get("default", NOTSET), renames=renames)
