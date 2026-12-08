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

from __future__ import annotations

import inspect
from collections import abc
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal

from pydantic import Field, computed_field, field_validator, model_validator

from airflow._shared.module_loading import qualname
from airflow.api_fastapi.common.types import TimeDeltaWithValidation
from airflow.api_fastapi.core_api.base import BaseModel
from airflow.task.priority_strategy import (
    get_weight_rule_from_priority_weight_strategy,
    validate_and_load_priority_weight_strategy,
)

if TYPE_CHECKING:
    from airflow.serialization.definitions.param import SerializedParamsDict
    from airflow.task.priority_strategy import PriorityWeightStrategy


def _get_class_ref(obj) -> dict[str, str | None]:
    """Return the class_ref dict for obj."""
    module_path = getattr(obj, "_task_module", None)
    if module_path is None:
        module_type = inspect.getmodule(obj)
        module_path = module_type.__name__ if module_type else None

    class_name = obj.task_type

    return {
        "module_path": module_path,
        "class_name": class_name,
    }


class TaskBindingResponse(BaseModel):
    """
    A task field whose value each run chooses, with ``dag.param()`` or ``by_run_type()`` (AIP-117).

    ``source`` is ``cluster_policy`` for a bound field that a cluster policy assigned while the Dag was
    parsed: the field then holds that literal for every run.
    """

    field: str
    source: Literal["param", "run_type", "cluster_policy"]
    param: str | None = None
    run_types: dict[str, Any] | None = None
    allowed_values: list[Any] = Field(default_factory=list)
    minimum: int | None = Field(default=None, description="Set for an integer param bounded by a range.")
    maximum: int | None = Field(default=None, description="Set for an integer param bounded by a range.")


def _get_bindings(task) -> list[dict[str, Any]]:
    bindings: list[dict[str, Any]] = []
    for field, lookup in sorted(task.scheduling_lookups.items()):
        kind, arg = lookup.sources[0]
        binding: dict[str, Any] = {"field": field, "source": kind}
        if kind == "param":
            binding["param"] = arg
            schema = task.dag.params.get_param(arg).schema if task.dag and arg in task.dag.params else {}
            if "enum" not in schema and "minimum" in schema and "maximum" in schema:
                binding.update(minimum=schema["minimum"], maximum=schema["maximum"])
                bindings.append(binding)
                continue
        else:
            binding["run_types"] = {**arg, "default": lookup.default}
        binding["allowed_values"] = lookup.get_possible_values(field, task.dag) if task.dag else []
        bindings.append(binding)
    bindings.extend(
        {"field": field, "source": "cluster_policy"} for field in sorted(task.policy_fixed_fields)
    )
    return bindings


class TaskResponse(BaseModel):
    """Task serializer for responses."""

    task_id: str | None
    task_display_name: str | None
    owner: str | None
    start_date: datetime | None
    end_date: datetime | None
    trigger_rule: str | None
    depends_on_past: bool
    wait_for_downstream: bool
    retries: float | None
    queue: str | None
    pool: str | None
    pool_slots: float | None
    execution_timeout: TimeDeltaWithValidation | None
    retry_delay: TimeDeltaWithValidation | None
    retry_exponential_backoff: float
    priority_weight: float | None
    weight_rule: str | None
    ui_color: str | None
    ui_fgcolor: str | None
    template_fields: list[str] | None
    downstream_task_ids: list[str] | None
    doc_md: str | None
    operator_name: str | None
    params: abc.MutableMapping | None
    class_ref: dict | None
    is_mapped: bool | None
    bindings: list[TaskBindingResponse] = Field(
        default_factory=list,
        description="The fields whose value a run chooses, and those a cluster policy fixed instead.",
    )

    @model_validator(mode="before")
    @classmethod
    def validate_model(cls, task: Any) -> Any:
        task.__dict__.update(
            {"class_ref": _get_class_ref(task), "is_mapped": task.is_mapped, "bindings": _get_bindings(task)}
        )
        return task

    @field_validator("weight_rule", mode="before")
    @classmethod
    def validate_weight_rule(cls, wr: str | PriorityWeightStrategy | None) -> str | None:
        """Validate the weight_rule property."""
        if wr is None:
            return None
        if isinstance(wr, str):
            return wr
        strat_type = type(validate_and_load_priority_weight_strategy(wr))
        try:
            return get_weight_rule_from_priority_weight_strategy(strat_type)
        except KeyError:
            return qualname(strat_type)

    @field_validator("params", mode="before")
    @classmethod
    def get_params(cls, params: SerializedParamsDict | None) -> dict | None:
        """Convert params attribute to dict representation."""
        if params is None:
            return None
        return {k: v.dump() for k, v in params.items()}

    # Mypy issue https://github.com/python/mypy/issues/1362
    @computed_field  # type: ignore[prop-decorator]
    @property
    def extra_links(self) -> list[str]:
        """Extract and return extra_links."""
        return getattr(self, "operator_extra_links", [])


class TaskCollectionResponse(BaseModel):
    """Task collection serializer for responses."""

    tasks: list[TaskResponse]
    total_entries: int
