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
"""Report where a task instance's bound pool, pool_slots, priority_weight and queue came from (AIP-117)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import structlog

from airflow.api_fastapi.core_api.datamodels.task_instances import (
    TaskInstanceBoundFieldResponse,
    TaskInstanceResponse,
)
from airflow.api_fastapi.core_api.services.public.task_coordinates import task_coordinate_response
from airflow.models.run_scheduling import RunSchedulingResolver, has_bound_fields

if TYPE_CHECKING:
    from uuid import UUID

    from airflow.models.task_coordinates import TaskCoordinateResolver
    from airflow.models.taskinstance import TaskInstance
    from airflow.serialization.definitions.dag import SerializedDAG

log = structlog.get_logger(__name__)


def build_task_instance_response(ti: TaskInstance, resolver: TaskCoordinateResolver) -> TaskInstanceResponse:
    """
    Build the response of an endpoint that returns one task instance, with its bound field sources.

    Responses holding several task instances leave ``bound_fields`` as null, so that a page does not
    load every Dag version on it.
    """
    response = task_coordinate_response(TaskInstanceResponse, ti, resolver)
    response.bound_fields = get_bound_fields(ti, resolver)
    return response


def get_bound_fields(
    ti: TaskInstance, resolver: TaskCoordinateResolver
) -> list[TaskInstanceBoundFieldResponse]:
    """
    Return the source of each bound field of a task instance.

    Loads the task instance's Dag version through ``resolver``. The run's conf and run type come from
    ``dag_run``, which the single task instance queries join. Writes nothing.
    """
    if ti.dag_version_id is None or (dag := _load_dag(resolver, ti.dag_version_id)) is None:
        return []
    if not has_bound_fields(dag) or (task := dag.task_dict.get(ti.task_id)) is None:
        return []
    run = ti.dag_run
    scheduling = RunSchedulingResolver(dag=dag, run_type=run.run_type, conf=run.conf, session=None)
    stored = {
        "pool": ti.pool,
        "pool_slots": ti.pool_slots,
        "priority_weight": ti.priority_weight,
        "queue": ti.queue,
    }
    return [
        TaskInstanceBoundFieldResponse.model_validate(source, from_attributes=True)
        for source in scheduling.get_bound_field_sources(task, stored)
    ]


def _load_dag(resolver: TaskCoordinateResolver, version_id: UUID) -> SerializedDAG | None:
    try:
        return resolver.get_dag(version_id)
    except Exception:
        # The sources are an addition to the response, so a Dag version that no longer deserializes
        # leaves them empty instead of failing the request.
        log.warning(
            "cannot load Dag version for bound field sources", dag_version_id=str(version_id), exc_info=True
        )
        return None
