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

import json
from unittest import mock

import attrs
import pytest
from sqlalchemy import delete, select
from sqlalchemy.exc import OperationalError

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.exceptions import ParamValidationError
from airflow.jobs.job import Job
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.models.dag import DagModel
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import DBDagBag
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagrun import DagRun, get_or_create_dagrun
from airflow.models.log import Log
from airflow.models.pool import Pool
from airflow.models.run_scheduling import (
    FALLBACK_EVENT,
    RunSchedulingResolver,
    SchedulingValueRejected,
    has_bound_fields,
)
from airflow.models.task_coordinates import TaskCoordinateResolver
from airflow.models.taskinstance import TaskInstance as TI, clear_task_instances
from airflow.models.team import Team
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Param, by_run_type, task_group
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.definitions.lookup import apply_policy_writes
from airflow.settings import get_policy_plugin_manager
from airflow.task.priority_strategy import PriorityWeightStrategy
from airflow.utils.state import DagRunState, State, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dags, clear_db_logs, clear_db_pools, clear_db_runs
from tests_common.test_utils.mapping import expand_mapped_task
from tests_common.test_utils.mock_operators import MockOperator
from tests_common.test_utils.team import attach_dag_to_team

pytestmark = pytest.mark.db_test

RUN_AFTER = timezone.datetime(2026, 1, 1)
FIELDS = ("pool", "pool_slots", "priority_weight", "queue")


def pool_params() -> dict[str, Param]:
    return {"warehouse_pool": Param("wh_small", enum=["wh_small", "wh_large"])}


@pytest.fixture(autouse=True)
def _clean_db():
    clear_db_runs()
    clear_db_dags()
    clear_db_pools()
    clear_db_logs()
    yield
    clear_db_runs()
    clear_db_dags()
    clear_db_pools()
    clear_db_logs()


@pytest.fixture
def pools(session):
    for name, slots in [("wh_small", 2), ("wh_large", 16)]:
        session.add(Pool(pool=name, slots=slots, include_deferred=False))
    session.commit()


@pytest.fixture(params=[True, False], ids=["bulk-insert", "mutation-hook"])
def hook_is_noop(request, monkeypatch):
    """Run each test through both task instance creation paths."""
    monkeypatch.setattr(settings.task_instance_mutation_hook, "is_noop", request.param)
    return request.param


def _create_run(dag, session, *, run_type=DagRunType.MANUAL, conf=None):
    """
    Create a run the way a request or the scheduler does.

    ``dag_maker.create_dagrun`` calls ``refresh_from_task`` on every new task instance afterwards,
    which would hide what the creation path wrote.
    """
    return dag.create_dagrun(
        run_id=f"{run_type.value}__aip117",
        logical_date=None,
        run_after=RUN_AFTER,
        conf=conf,
        run_type=run_type,
        triggered_by=DagRunTriggeredByType.TEST,
        state=DagRunState.RUNNING,
        session=session,
    )


def _ti_values(session, dag_run, task_id: str) -> dict:
    ti = session.scalar(select(TI).where(TI.run_id == dag_run.run_id, TI.task_id == task_id))
    return {field: getattr(ti, field) for field in FIELDS}


def _weights(session, dag_run) -> dict[str, int]:
    rows = session.execute(select(TI.task_id, TI.priority_weight).where(TI.run_id == dag_run.run_id))
    return dict(rows.tuples().all())


def _fallback_events(session) -> list[Log]:
    return list(session.scalars(select(Log).where(Log.event == FALLBACK_EVENT)))


@pytest.mark.usefixtures("pools", "hook_is_noop")
class TestCreation:
    @pytest.mark.parametrize(
        ("run_type", "conf", "expected"),
        [
            pytest.param(
                DagRunType.MANUAL, {"warehouse_pool": "wh_large"}, "wh_large", id="manual-with-conf"
            ),
            pytest.param(DagRunType.SCHEDULED, None, "wh_small", id="scheduled-without-conf"),
        ],
    )
    def test_param_binding(self, dag_maker, session, run_type, conf, expected):
        with dag_maker("d", params=pool_params(), session=session) as dag:
            EmptyOperator(task_id="merge", pool=dag.param("warehouse_pool"))
        dr = _create_run(dag_maker.serialized_dag, session, run_type=run_type, conf=conf)
        assert _ti_values(session, dr, "merge")["pool"] == expected

    @conf_vars({("core", "dag_run_conf_overrides_params"): "False"})
    def test_param_binding_ignores_conf_when_conf_cannot_override_params(self, dag_maker, session):
        with dag_maker("d", params=pool_params(), session=session) as dag:
            EmptyOperator(task_id="merge", pool=dag.param("warehouse_pool"))
        dr = _create_run(dag_maker.serialized_dag, session, conf={"warehouse_pool": "wh_large"})
        assert _ti_values(session, dr, "merge")["pool"] == "wh_small"

    @pytest.mark.parametrize(
        ("run_type", "expected"),
        [(DagRunType.BACKFILL_JOB, "wh_large"), (DagRunType.MANUAL, "wh_small")],
    )
    def test_run_type_binding(self, dag_maker, session, run_type, expected):
        with dag_maker("d", session=session):
            EmptyOperator(task_id="load", pool=by_run_type(backfill="wh_large", default="wh_small"))
        dr = _create_run(dag_maker.serialized_dag, session, run_type=run_type)
        assert _ti_values(session, dr, "load")["pool"] == expected

    @pytest.mark.parametrize(
        "conf",
        [{"slots": 4, "priority": 50}, {"slots": 4.0, "priority": 50.0}],
        ids=["ints", "integral-floats"],
    )
    def test_int_params(self, dag_maker, session, conf):
        params = {
            "slots": Param(1, enum=[1, 4]),
            "priority": Param(5, type="integer", minimum=1, maximum=100),
        }
        with dag_maker("d", params=params, session=session) as dag:
            first = EmptyOperator(
                task_id="first", pool_slots=dag.param("slots"), priority_weight=dag.param("priority")
            )
            first >> EmptyOperator(task_id="second")
        dr = _create_run(dag_maker.serialized_dag, session, conf=conf)
        # The default weight rule is downstream, so the bound weight is summed with the second task's.
        assert _ti_values(session, dr, "first") == {
            "pool": "default_pool",
            "pool_slots": 4,
            "priority_weight": 51,
            "queue": "default",
        }

    @pytest.mark.parametrize(
        ("weight_rule", "expected"),
        [
            pytest.param("absolute", {"a": 50, "b": 2, "c": 3}, id="absolute"),
            pytest.param("downstream", {"a": 55, "b": 5, "c": 3}, id="downstream"),
            # b and c have no binding, but sum a's bound weight.
            pytest.param("upstream", {"a": 50, "b": 52, "c": 55}, id="upstream"),
        ],
    )
    def test_bound_weight_goes_through_weight_rule(self, dag_maker, session, weight_rule, expected):
        params = {"priority": Param(5, type="integer", minimum=1, maximum=100)}
        with dag_maker("d", params=params, default_args={"weight_rule": weight_rule}, session=session) as dag:
            (
                EmptyOperator(task_id="a", priority_weight=dag.param("priority"))
                >> EmptyOperator(task_id="b", priority_weight=2)
                >> EmptyOperator(task_id="c", priority_weight=3)
            )
        dr = _create_run(dag_maker.serialized_dag, session, conf={"priority": 50})
        assert _weights(session, dr) == expected

    @pytest.mark.parametrize("bound", [False, True], ids=["literal", "binding-with-same-default"])
    def test_binding_whose_default_is_the_literal_changes_no_weight(self, dag_maker, session, bound):
        params = {"priority": Param(5, type="integer", minimum=1, maximum=100)}
        with dag_maker("d", params=params, session=session) as dag:
            (
                EmptyOperator(task_id="a", priority_weight=dag.param("priority") if bound else 5)
                >> EmptyOperator(task_id="b", priority_weight=2)
                >> EmptyOperator(task_id="c", priority_weight=3)
            )
        dr = _create_run(dag_maker.serialized_dag, session)
        assert _weights(session, dr) == {"a": 10, "b": 5, "c": 3}

    def test_summed_weight_is_clamped(self, dag_maker, session):
        params = {"priority": Param(1, type="integer", minimum=1, maximum=2147483647)}
        with dag_maker("d", params=params, session=session) as dag:
            EmptyOperator(task_id="a", priority_weight=dag.param("priority")) >> EmptyOperator(task_id="b")
        dr = _create_run(dag_maker.serialized_dag, session, conf={"priority": 2147483647})
        assert _weights(session, dr) == {"a": 2147483647, "b": 1}

    def test_custom_weight_strategy_keeps_its_weight(self, dag_maker, session):
        class ConstantWeight(PriorityWeightStrategy):
            def get_weight(self, ti):
                return 42

        params = {"priority": Param(5, type="integer", minimum=1, maximum=100)}
        with dag_maker("d", params=params, session=session) as dag:
            EmptyOperator(task_id="a", priority_weight=dag.param("priority")) >> EmptyOperator(
                task_id="b", priority_weight=2
            )
        sdag = dag_maker.serialized_dag
        # Parsing rejects a custom strategy next to a bound weight, so swap one in afterwards.
        sdag.task_dict["b"]._weight_rule = ConstantWeight()
        dr = _create_run(sdag, session, conf={"priority": 50})
        assert _weights(session, dr) == {"a": 52, "b": 42}

    @pytest.mark.parametrize(
        ("default", "conf"),
        [
            pytest.param("wh_small", {"p": "nowhere"}, id="chosen-by-conf"),
            pytest.param("nowhere", None, id="default"),
        ],
    )
    def test_request_with_unknown_pool_is_rejected(self, dag_maker, session, default, conf):
        params = {"p": Param(default, enum=["wh_small", "nowhere"])}
        with dag_maker("d", params=params, session=session) as dag:
            EmptyOperator(task_id="t", pool=dag.param("p"))
        with pytest.raises(SchedulingValueRejected, match="pool='nowhere' cannot be used"):
            _create_run(dag_maker.serialized_dag, session, conf=conf)

    @pytest.mark.parametrize(("conf", "rejected"), [({"q": "java_q"}, True), (None, False)])
    def test_request_with_queue_on_another_runtime_is_rejected(self, dag_maker, session, conf, rejected):
        with dag_maker(
            "d", params={"q": Param("default", enum=["default", "java_q"])}, session=session
        ) as dag:
            EmptyOperator(task_id="t", queue=dag.param("q"))
        # Parsed without the option, as when the Dag processor and the API server are configured apart.
        with conf_vars({("sdk", "queue_to_coordinator"): json.dumps({"java_q": "java"})}):
            if rejected:
                with pytest.raises(SchedulingValueRejected, match="queue='java_q' cannot be used"):
                    _create_run(dag_maker.serialized_dag, session, conf=conf)
            else:
                _create_run(dag_maker.serialized_dag, session, conf=conf)

    @pytest.mark.parametrize("run_type", [DagRunType.SCHEDULED, DagRunType.ASSET_TRIGGERED])
    def test_run_the_scheduler_creates_with_unknown_pool_is_not_rejected(self, dag_maker, session, run_type):
        with dag_maker("d", session=session):
            EmptyOperator(task_id="t", pool=by_run_type(**{run_type.value: "nowhere"}, default="wh_small"))
        dr = _create_run(dag_maker.serialized_dag, session, run_type=run_type)
        assert _ti_values(session, dr, "t")["pool"] == "nowhere"

    @pytest.mark.parametrize("bound_field", ["pool_slots", "pool"])
    def test_request_with_pool_slots_above_pool_is_rejected(self, dag_maker, session, bound_field):
        params = {
            "n": Param(1, type="integer", minimum=1, maximum=8),
            "p": Param("wh_small", enum=["wh_small"]),
        }
        with dag_maker("d", params=params, session=session) as dag:
            EmptyOperator(
                task_id="t",
                pool=dag.param("p") if bound_field == "pool" else "wh_small",
                pool_slots=dag.param("n") if bound_field == "pool_slots" else 3,
            )
        with pytest.raises(SchedulingValueRejected, match="pool_slots=3"):
            _create_run(dag_maker.serialized_dag, session, conf={"n": 3})

    @pytest.mark.parametrize(
        ("conf", "expected"), [({"warehouse_pool": "wh_large"}, "wh_large"), (None, "wh_small")]
    )
    def test_mapped_task_instances_get_param_value(self, dag_maker, session, conf, expected):
        with dag_maker("d", params=pool_params(), session=session) as dag:
            MockOperator.partial(task_id="mapped", pool=dag.param("warehouse_pool")).expand(arg2=[1, 2, 3])
        dr = _create_run(dag_maker.serialized_dag, session, conf=conf)
        dr.task_instance_scheduling_decisions(session=session)
        session.flush()
        pools = session.scalars(select(TI.pool).where(TI.run_id == dr.run_id, TI.task_id == "mapped")).all()
        assert pools == [expected] * 3

    @mock.patch.object(
        RunSchedulingResolver,
        "_compute_field",
        autospec=True,
        side_effect=RunSchedulingResolver._compute_field,
    )
    def test_mapped_task_is_resolved_once(self, compute, dag_maker, session):
        with dag_maker("d", params=pool_params(), session=session) as dag:
            MockOperator.partial(task_id="mapped", pool=dag.param("warehouse_pool")).expand(arg2=[1, 2, 3])
        # A scheduled run, so no request check resolves the fields first.
        dr = _create_run(
            dag_maker.serialized_dag,
            session,
            run_type=DagRunType.SCHEDULED,
            conf={"warehouse_pool": "wh_large"},
        )
        dr.task_instance_scheduling_decisions(session=session)
        pools = session.scalars(select(TI.pool).where(TI.run_id == dr.run_id, TI.task_id == "mapped")).all()
        assert pools == ["wh_large"] * 3
        assert compute.call_count == 1

    def test_mapped_task_expanded_from_upstream_gets_run_type_value(self, dag_maker, session):
        with dag_maker("d", session=session):
            upstream = EmptyOperator(task_id="upstream")
            MockOperator.partial(
                task_id="mapped", pool=by_run_type(backfill="wh_large", default="wh_small")
            ).expand(arg2=upstream.output)
        sdag = dag_maker.serialized_dag
        dr = _create_run(sdag, session, run_type=DagRunType.BACKFILL_JOB)

        expand_mapped_task(sdag.get_task("mapped"), dr.run_id, "upstream", 3, session)
        session.flush()

        pools = session.scalars(select(TI.pool).where(TI.run_id == dr.run_id, TI.task_id == "mapped")).all()
        assert pools == ["wh_large"] * 3

    def test_dag_default_args_reach_tasks_created_after(self, dag_maker, session):
        with dag_maker("d", params=pool_params(), session=session) as dag:
            EmptyOperator(task_id="before")
            dag.default_args["pool"] = dag.param("warehouse_pool")
            EmptyOperator(task_id="after")
        dr = _create_run(dag_maker.serialized_dag, session, conf={"warehouse_pool": "wh_large"})
        assert _ti_values(session, dr, "before")["pool"] == "default_pool"
        assert _ti_values(session, dr, "after")["pool"] == "wh_large"

    def test_loop_pass_gets_bound_values(self, dag_maker, session):
        params = {**pool_params(), "priority": Param(5, type="integer", minimum=1, maximum=100)}
        with dag_maker("d", params=params, default_args={"weight_rule": "absolute"}, session=session) as dag:

            @task_group
            def body():
                EmptyOperator(
                    task_id="work", pool=dag.param("warehouse_pool"), priority_weight=dag.param("priority")
                )

            loop = create_loop(body, max_iterations=3, until=lambda loop: True)
        dr = _create_run(
            dag_maker.serialized_dag, session, conf={"warehouse_pool": "wh_large", "priority": 50}
        )
        first_pass = dr.get_task_instances(session=session)
        for ti in first_pass:
            ti.state = TaskInstanceState.SUCCESS
        gate = next(ti for ti in first_pass if ti.task_id == loop.gate_task_id)
        session.flush()
        # The group refers to its Dag weakly, so the resolver that loaded it must outlive the call.
        resolver = TaskCoordinateResolver(DBDagBag(), session)
        group, _ = resolver.loop_context(gate)

        dr.complete_loop_gate(
            gate, group, TaskInstanceState.SUCCESS, stop=False, reason=None, session=session
        )
        session.flush()

        second_pass = session.execute(
            select(TI.pool, TI.priority_weight).where(
                TI.run_id == dr.run_id, TI.task_id == "body.work", TI.region_index == 2
            )
        ).all()
        assert [tuple(row) for row in second_pass] == [("wh_large", 50)]


@pytest.mark.usefixtures("pools")
class TestRefresh:
    @staticmethod
    def _make_dag(dag_maker, session):
        params = {**pool_params(), "priority": Param(5, type="integer", minimum=1, maximum=100)}
        with dag_maker("d", params=params, session=session) as dag:
            EmptyOperator(
                task_id="t", pool=dag.param("warehouse_pool"), priority_weight=dag.param("priority")
            ) >> EmptyOperator(task_id="after", priority_weight=2)
        return dag_maker.serialized_dag

    def test_clear_writes_bound_values_again(self, dag_maker, session):
        dr = _create_run(
            self._make_dag(dag_maker, session), session, conf={"warehouse_pool": "wh_large", "priority": 50}
        )
        ti = dr.get_task_instance("t", session=session)
        ti.pool, ti.priority_weight, ti.state = "elsewhere", 1, TaskInstanceState.FAILED
        session.flush()

        clear_task_instances([ti], session)
        session.flush()

        values = _ti_values(session, dr, "t")
        assert (values["pool"], values["priority_weight"]) == ("wh_large", 52)
        assert _fallback_events(session) == []

    def test_retry_writes_bound_values_again(self, dag_maker, session):
        sdag = self._make_dag(dag_maker, session)
        dr = _create_run(sdag, session, conf={"warehouse_pool": "wh_large", "priority": 50})
        ti = dr.get_task_instance("t", session=session)
        ti.pool, ti.priority_weight, ti.state = "elsewhere", 1, TaskInstanceState.UP_FOR_RETRY
        ti.task = sdag.get_task("t")
        session.flush()

        dr.schedule_tis([ti], session=session)

        assert (ti.pool, ti.priority_weight) == ("wh_large", 52)


@pytest.mark.usefixtures("pools")
class TestDagVersionFallback:
    CONF = {"warehouse_pool": "wh_large", "slots": 2, "batch": 5}

    @staticmethod
    def _make_version(dag_maker, session, params, bundle_version, *, mapped=False, bind_slots=False):
        with dag_maker("d", params=params, bundle_version=bundle_version, session=session) as dag:
            bound = {"pool": dag.param("warehouse_pool")}
            if bind_slots:
                bound["pool_slots"] = dag.param("slots")
            if mapped:
                MockOperator.partial(task_id="t", **bound).expand(arg2=[1, 2, 3])
            else:
                EmptyOperator(task_id="t", **bound)
        return dag_maker.serialized_dag

    @staticmethod
    def _clear(dr, session):
        tis = [ti for ti in dr.get_task_instances(session=session) if ti.task_id == "t"]
        for ti in tis:
            ti.state = TaskInstanceState.FAILED
        session.flush()
        clear_task_instances(tis, session, run_on_latest_version=True)
        session.flush()
        # A cleared attempt is archived, and a new task instance row takes its place.
        return session.scalars(
            select(TI).where(TI.run_id == dr.run_id, TI.task_id == "t").order_by(TI.map_index)
        ).all()

    def _clear_on_new_version(self, dag_maker, session, new_params, **task_kwargs):
        params = {**pool_params(), "slots": Param(1, enum=[1, 2])}
        dr = _create_run(
            self._make_version(dag_maker, session, params, "v1", **task_kwargs), session, conf=self.CONF
        )
        first_version_id = dr.created_dag_version_id
        self._make_version(dag_maker, session, new_params, "v2", **task_kwargs)
        cleared = self._clear(dr, session)
        assert first_version_id not in {ti.dag_version_id for ti in cleared}, (
            "Checking the new version is used"
        )
        return dr, cleared

    def test_value_outside_new_bound_falls_back_and_is_audited(self, dag_maker, session):
        dr, (ti,) = self._clear_on_new_version(
            dag_maker, session, {"warehouse_pool": Param("wh_small", enum=["wh_small"])}
        )

        assert ti.pool == "wh_small"
        (event,) = _fallback_events(session)
        assert (event.dag_id, event.task_id, event.run_id) == ("d", "t", dr.run_id)
        assert json.loads(event.extra) == {
            "dag_version_id": str(ti.dag_version_id),
            "fields": [
                {
                    "field": "pool",
                    "param": "warehouse_pool",
                    "value": "wh_small",
                    "reason": "'wh_large' is outside the bound of param 'warehouse_pool' in this Dag version",
                }
            ],
        }

    def test_fields_falling_back_together_give_one_event(self, dag_maker, session):
        new_params = {"warehouse_pool": Param("wh_small", enum=["wh_small"]), "slots": Param(1, enum=[1])}
        _, (ti,) = self._clear_on_new_version(dag_maker, session, new_params, bind_slots=True)

        assert (ti.pool, ti.pool_slots) == ("wh_small", 1)
        (event,) = _fallback_events(session)
        fields = json.loads(event.extra)["fields"]
        assert {entry["field"]: entry["value"] for entry in fields} == {"pool": "wh_small", "pool_slots": 1}

    def test_later_write_from_the_same_version_adds_no_event(self, dag_maker, session):
        dr, _ = self._clear_on_new_version(
            dag_maker, session, {"warehouse_pool": Param("wh_small", enum=["wh_small"])}
        )
        # A later request loads the run afresh, without the resolver the first clear cached on it.
        session.expunge_all()
        dr = session.scalar(select(DagRun).where(DagRun.dag_id == "d", DagRun.run_id == dr.run_id))

        (ti,) = self._clear(dr, session)

        assert ti.pool == "wh_small"
        assert len(_fallback_events(session)) == 1

    def test_write_from_another_version_adds_an_event(self, dag_maker, session):
        dr, (first,) = self._clear_on_new_version(
            dag_maker, session, {"warehouse_pool": Param("wh_small", enum=["wh_small"])}
        )
        self._make_version(
            dag_maker, session, {"warehouse_pool": Param("wh_small", enum=["wh_small", "wh_medium"])}, "v3"
        )

        (second,) = self._clear(dr, session)

        events = _fallback_events(session)
        assert sorted(json.loads(event.extra)["dag_version_id"] for event in events) == sorted(
            [str(first.dag_version_id), str(second.dag_version_id)]
        )

    @pytest.mark.parametrize(
        "new_params",
        [
            pytest.param(
                {"warehouse_pool": Param("wh_small", enum=["wh_large", "wh_small"])}, id="still-inside"
            ),
            pytest.param(
                {**pool_params(), "batch": Param(1, type="integer", maximum=3)},
                id="another-param-is-now-invalid",
            ),
        ],
    )
    def test_value_inside_new_bound_is_kept(self, dag_maker, session, new_params):
        _, (ti,) = self._clear_on_new_version(dag_maker, session, new_params)

        assert ti.pool == "wh_large"
        assert _fallback_events(session) == []

    def test_mapped_task_falls_back_with_one_event(self, dag_maker, session):
        _, tis = self._clear_on_new_version(
            dag_maker, session, {"warehouse_pool": Param("wh_small", enum=["wh_small"])}, mapped=True
        )

        assert [ti.pool for ti in tis] == ["wh_small"] * 3
        assert len(_fallback_events(session)) == 1

    @pytest.mark.usefixtures("hook_is_noop")
    def test_normal_run_writes_no_event(self, dag_maker, session):
        with dag_maker("d", params=pool_params(), session=session) as dag:
            EmptyOperator(task_id="t", pool=dag.param("warehouse_pool"))
        _create_run(dag_maker.serialized_dag, session, conf={"warehouse_pool": "wh_large"})
        assert _fallback_events(session) == []


@pytest.mark.usefixtures("pools")
class TestTeams:
    @staticmethod
    def _drop_teams(session):
        session.execute(delete(Pool).where(Pool.pool.in_(["pool_a", "pool_b"])))
        session.execute(delete(DagBundleModel).where(DagBundleModel.name == "bundle_a"))
        session.execute(delete(Team).where(Team.name.in_(["team_a", "team_b"])))
        session.commit()

    @pytest.fixture
    def team_pools(self, dag_maker, session):
        self._drop_teams(session)
        params = {"p": Param("wh_small", enum=["wh_small", "pool_a", "pool_b"])}
        with dag_maker("d", params=params, session=session) as dag:
            EmptyOperator(task_id="t", pool=dag.param("p"))
        with (
            conf_vars({("core", "multi_team"): "True"}),
            attach_dag_to_team(session, "d", bundle_name="bundle_a", team_name="team_a"),
        ):
            session.add(Team(name="team_b"))
            session.flush()
            session.add_all(
                [
                    Pool(pool="pool_a", slots=4, include_deferred=False, team_name="team_a"),
                    Pool(pool="pool_b", slots=4, include_deferred=False, team_name="team_b"),
                ]
            )
            session.commit()
            try:
                yield dag_maker.serialized_dag
            finally:
                session.rollback()
                session.execute(delete(Pool).where(Pool.pool.in_(["pool_a", "pool_b"])))
                session.commit()
        self._drop_teams(session)

    @pytest.mark.parametrize(
        ("pool", "rejected"),
        [
            pytest.param("pool_a", False, id="own-team"),
            pytest.param("wh_small", False, id="global"),
            pytest.param("pool_b", True, id="other-team"),
        ],
    )
    def test_team_rule(self, team_pools, session, pool, rejected):
        if rejected:
            with pytest.raises(SchedulingValueRejected, match=f"pool={pool!r} cannot be used"):
                _create_run(team_pools, session, conf={"p": pool})
        else:
            dr = _create_run(team_pools, session, conf={"p": pool})
            assert _ti_values(session, dr, "t")["pool"] == pool

    @mock.patch.object(
        DagModel, "get_team_name", autospec=True, side_effect=OperationalError("SELECT", {}, Exception())
    )
    def test_team_lookup_error_rejects_the_run(self, _, team_pools, session):
        with pytest.raises(SchedulingValueRejected, match="pool='pool_a' cannot be used"):
            _create_run(team_pools, session, conf={"p": "pool_a"})

    def test_dag_without_team_cannot_use_a_team_pool(self, team_pools, dag_maker, session):
        params = {"p": Param("wh_small", enum=["wh_small", "pool_a"])}
        with dag_maker("no_team", params=params, session=session) as dag:
            EmptyOperator(task_id="t", pool=dag.param("p"))
        with pytest.raises(SchedulingValueRejected, match="pool='pool_a' cannot be used"):
            _create_run(dag_maker.serialized_dag, session, conf={"p": "pool_a"})


@pytest.mark.usefixtures("pools")
@pytest.mark.parametrize(
    ("field", "policy_value"), [("pool", "wh_small"), ("priority_weight", 7)], ids=["pool", "weight"]
)
@pytest.mark.parametrize("path", ["creation", "mapped-expansion", "clear", "retry", "loop-pass"])
@pytest.mark.parametrize("policy", ["mutation-hook", "task-policy"])
def test_cluster_policy_has_the_last_word(dag_maker, session, monkeypatch, field, policy_value, path, policy):
    params = {**pool_params(), "priority": Param(5, type="integer", minimum=1, maximum=100)}
    task_id = "body.t" if path == "loop-pass" else "t"
    with dag_maker("d", params=params, default_args={"weight_rule": "absolute"}, session=session) as dag:
        bound = {"pool": dag.param("warehouse_pool"), "priority_weight": dag.param("priority")}
        if path == "mapped-expansion":
            upstream = EmptyOperator(task_id="upstream")
            MockOperator.partial(task_id="t", **bound).expand(arg2=upstream.output)
        elif path == "loop-pass":

            @task_group
            def body():
                EmptyOperator(task_id="t", **bound)

            loop = create_loop(body, max_iterations=3, until=lambda loop: True)
        else:
            EmptyOperator(task_id="t", **bound)
        if policy == "task-policy":
            # As DagBag.bag_dag runs settings.task_policy; dag_maker serializes the Dag on leaving the block.
            with apply_policy_writes(dag):
                setattr(dag.get_task(task_id), field, policy_value)
    sdag = dag_maker.serialized_dag
    if policy == "task-policy":
        assert field not in sdag.get_task(task_id).scheduling_lookups
        assert sdag.get_task(task_id).policy_fixed_fields == (field,)
    # Neither the default nor the policy's value, so a bound value written last would show.
    conf = {"warehouse_pool": "wh_large", "priority": 50}
    if path != "creation":
        monkeypatch.setattr(settings.task_instance_mutation_hook, "is_noop", True)
        dr = _create_run(sdag, session, conf=conf)
        tis = dr.get_task_instances(session=session)
        if path == "clear":
            ti = dr.get_task_instance("t", session=session)
            ti.state = TaskInstanceState.FAILED
        elif path == "retry":
            ti = dr.get_task_instance("t", session=session)
            ti.state = TaskInstanceState.UP_FOR_RETRY
        elif path == "loop-pass":
            for loop_ti in tis:
                loop_ti.state = TaskInstanceState.SUCCESS
        session.flush()

    def mutate(task_instance, dag_run=None):
        if policy == "mutation-hook":
            setattr(task_instance, field, policy_value)

    monkeypatch.setattr(settings.task_instance_mutation_hook, "is_noop", False)
    with mock.patch.object(
        get_policy_plugin_manager().hook, "task_instance_mutation_hook", autospec=True, side_effect=mutate
    ):
        if path == "creation":
            dr = _create_run(sdag, session, conf=conf)
        elif path == "mapped-expansion":
            expand_mapped_task(sdag.get_task("t"), dr.run_id, "upstream", 3, session)
        elif path == "clear":
            clear_task_instances([ti], session)
        elif path == "retry":
            ti.task = sdag.get_task("t")
            dr.schedule_tis([ti], session=session)
        else:
            gate = next(loop_ti for loop_ti in tis if loop_ti.task_id == loop.gate_task_id)
            resolver = TaskCoordinateResolver(DBDagBag(), session)
            group, _ = resolver.loop_context(gate)
            dr.complete_loop_gate(
                gate, group, TaskInstanceState.SUCCESS, stop=False, reason=None, session=session
            )
        session.flush()

    written = select(getattr(TI, field)).where(TI.run_id == dr.run_id, TI.task_id.in_(["t", "body.t"]))
    if path == "loop-pass":
        written = written.where(TI.region_index == 2)
    assert set(session.scalars(written)) == {policy_value}


@pytest.mark.usefixtures("pools")
class TestTestRun:
    """``dag.test()`` and ``airflow tasks test`` create their run with ``get_or_create_dagrun``."""

    @pytest.fixture
    def sdag(self, dag_maker, session):
        with dag_maker(
            "d", params={"p": Param("nowhere", enum=["nowhere", "wh_small"])}, session=session
        ) as dag:
            EmptyOperator(task_id="t", pool=dag.param("p"))
        return dag_maker.serialized_dag

    @staticmethod
    def _create_test_run(dag, session, *, triggered_by=DagRunTriggeredByType.TEST, conf=None):
        return get_or_create_dagrun(
            dag=dag,
            run_id="test__aip117",
            logical_date=None,
            data_interval=None,
            run_after=RUN_AFTER,
            conf=conf,
            triggered_by=triggered_by,
            triggering_user_name=None,
            start_date=RUN_AFTER,
            session=session,
        )

    @pytest.mark.parametrize("triggered_by", [DagRunTriggeredByType.TEST, DagRunTriggeredByType.CLI])
    def test_bound_pool_need_not_exist(self, sdag, session, triggered_by):
        dr = self._create_test_run(sdag, session, triggered_by=triggered_by)

        assert _ti_values(session, dr, "t")["pool"] == "nowhere"
        with pytest.raises(SchedulingValueRejected, match="pool='nowhere' cannot be used"):
            _create_run(sdag, session)

    def test_param_bound_still_applies(self, sdag, session):
        with pytest.raises(ParamValidationError, match="Invalid input for param p"):
            self._create_test_run(sdag, session, conf={"p": "wh_large"})


@pytest.mark.usefixtures("pools")
def test_dag_change_keeps_bound_values_of_unfinished_task_instances(dag_maker, session):
    """
    An unversioned bundle moves the run's unfinished task instances to a new Dag version.

    Their fields are not written again, so they keep the values of the version that wrote them.
    """
    with dag_maker("d", params=pool_params(), session=session) as dag:
        EmptyOperator(task_id="t", pool=dag.param("warehouse_pool"))
    dr = _create_run(dag_maker.serialized_dag, session)
    with dag_maker(
        "d", params={"warehouse_pool": Param("wh_large", enum=["wh_large"])}, session=session
    ) as dag:
        EmptyOperator(task_id="t", pool=dag.param("warehouse_pool"))
    new_version = DagVersion.get_latest_version("d", session=session)
    assert dr.created_dag_version_id != new_version.id

    SchedulerJobRunner(job=Job())._verify_integrity_if_dag_changed(dr, session)
    session.flush()

    written = session.execute(select(TI.dag_version_id, TI.pool).where(TI.run_id == dr.run_id)).one()
    assert tuple(written) == (new_version.id, "wh_small")


@mock.patch("airflow.models.dagrun.DagRun._build_scheduling_resolver", autospec=True)
def test_no_resolver_for_dags_without_bindings(build, dag_maker, session):
    with dag_maker("d", session=session):
        EmptyOperator(task_id="t")
    dr = _create_run(dag_maker.serialized_dag, session)
    ti = dr.get_task_instance("t", session=session)
    ti.state = State.FAILED
    session.flush()
    clear_task_instances([ti], session)
    build.assert_not_called()


class TestBoundFieldSources:
    @staticmethod
    def _build(dag_maker, session, *, run_type=DagRunType.MANUAL, conf=None):
        params = {**pool_params(), "priority": Param(5, type="integer", minimum=1, maximum=100)}
        with dag_maker("d", params=params, session=session) as dag:
            bound = EmptyOperator(
                task_id="bound",
                pool=dag.param("warehouse_pool"),
                pool_slots=by_run_type(backfill=4, default=1),
                priority_weight=dag.param("priority"),
            )
            fixed = EmptyOperator(task_id="fixed", queue="policy_queue")
            fixed.policy_fixed_fields = ["queue"]
            bound >> fixed
        return RunSchedulingResolver(dag=dag_maker.serialized_dag, run_type=run_type, conf=conf, session=None)

    @staticmethod
    def _sources(resolver, task_id, **stored):
        task = resolver.dag.get_task(task_id)
        return {
            source.field: (source.source, source.param, source.resolved_value)
            for source in resolver.get_bound_field_sources(task, stored)
        }

    @pytest.mark.parametrize(
        ("run_type", "conf", "stored", "expected"),
        [
            pytest.param(
                DagRunType.MANUAL,
                {"warehouse_pool": "wh_large"},
                {"pool": "wh_large", "pool_slots": 1},
                {"pool": ("param", "warehouse_pool", "wh_large"), "pool_slots": ("run_type", None, 1)},
                id="param-from-conf-and-run-type-default",
            ),
            pytest.param(
                DagRunType.BACKFILL_JOB,
                None,
                {"pool": "wh_small", "pool_slots": 4},
                {"pool": ("param", "warehouse_pool", "wh_small"), "pool_slots": ("run_type", None, 4)},
                id="param-default-and-run-type-value",
            ),
            pytest.param(
                DagRunType.MANUAL,
                {"warehouse_pool": "wh_medium"},
                {"pool": "wh_small", "pool_slots": 1},
                {"pool": ("fallback", "warehouse_pool", "wh_small"), "pool_slots": ("run_type", None, 1)},
                id="conf-outside-bound-falls-back",
            ),
            pytest.param(
                DagRunType.MANUAL,
                {"warehouse_pool": "wh_large"},
                {"pool": "hooked_pool", "pool_slots": 3},
                {"pool": ("changed", "warehouse_pool", "wh_large"), "pool_slots": ("changed", None, 1)},
                id="changed",
            ),
        ],
    )
    def test_source(self, dag_maker, session, run_type, conf, stored, expected):
        resolver = self._build(dag_maker, session, run_type=run_type, conf=conf)
        sources = self._sources(resolver, "bound", priority_weight=5, queue="default", **stored)
        assert {field: sources[field] for field in expected} == expected

    @conf_vars({("core", "dag_run_conf_overrides_params"): "False"})
    def test_conf_is_ignored_when_conf_cannot_override_params(self, dag_maker, session):
        resolver = self._build(dag_maker, session, conf={"warehouse_pool": "wh_large"})
        sources = self._sources(resolver, "bound", pool="wh_small")
        assert sources == {"pool": ("param", "warehouse_pool", "wh_small")}

    @pytest.mark.parametrize(
        ("stored", "expected"),
        [
            pytest.param(51, ("param", "priority", 51), id="final-weight"),
            pytest.param(50, ("changed", "priority", 51), id="declared-weight-is-not-the-final-one"),
        ],
    )
    def test_priority_weight_is_compared_after_the_weight_rule(self, dag_maker, session, stored, expected):
        resolver = self._build(dag_maker, session, conf={"priority": 50})
        # The default weight rule is downstream, so the fixed task's weight of 1 is added.
        assert self._sources(resolver, "bound", priority_weight=stored)["priority_weight"] == expected

    @pytest.mark.parametrize(
        ("stored", "expected"),
        [
            pytest.param("policy_queue", ("cluster_policy", None, "policy_queue"), id="policy-value"),
            pytest.param("hooked_queue", ("changed", None, "policy_queue"), id="changed-afterwards"),
        ],
    )
    def test_policy_fixed_field(self, dag_maker, session, stored, expected):
        resolver = self._build(dag_maker, session)
        assert self._sources(resolver, "fixed", queue=stored) == {"queue": expected}

    class _ConstantWeight(PriorityWeightStrategy):
        def get_weight(self, ti):
            return 3

    @pytest.mark.parametrize(
        ("weight_rule", "stored", "expected"),
        [
            pytest.param("downstream", 8, ("cluster_policy", None, 8), id="final-weight"),
            pytest.param("downstream", 7, ("changed", None, 8), id="declared-weight-is-not-the-final-one"),
            pytest.param(_ConstantWeight(), 3, ("cluster_policy", None, 3), id="custom-weight-rule"),
            pytest.param(
                "corp.prio.MissingStrategy", 7, ("cluster_policy", None, 7), id="weight-rule-not-loadable"
            ),
        ],
    )
    def test_policy_fixed_weight(self, dag_maker, session, weight_rule, stored, expected):
        with dag_maker("d", session=session):
            fixed = EmptyOperator(task_id="fixed", priority_weight=7)
            fixed.policy_fixed_fields = ["priority_weight"]
            fixed >> EmptyOperator(task_id="downstream")
        sdag = dag_maker.serialized_dag
        # Dag loading keeps a weight rule's string, so an API server without the rule's plugin loads it.
        sdag.get_task("fixed")._weight_rule = weight_rule
        resolver = RunSchedulingResolver(dag=sdag, run_type=DagRunType.MANUAL, conf=None, session=None)
        assert self._sources(resolver, "fixed", priority_weight=stored) == {"priority_weight": expected}

    def test_renamed_pool_matches_the_renamed_value(self, dag_maker, session):
        params = {"warehouse_pool": Param("default_pool", enum=["default_pool", "wh_large"])}
        with dag_maker("d", params=params, session=session) as dag:
            EmptyOperator(task_id="t", pool=dag.param("warehouse_pool"))
        sdag = dag_maker.serialized_dag
        task = sdag.get_task("t")
        # As the Dag processor renames default_pool to the team's default pool.
        task.scheduling_lookups = {
            "pool": attrs.evolve(task.scheduling_lookups["pool"], renames={"default_pool": "team_a_pool"})
        }
        resolver = RunSchedulingResolver(dag=sdag, run_type=DagRunType.MANUAL, conf=None, session=None)
        assert self._sources(resolver, "t", pool="team_a_pool") == {
            "pool": ("param", "warehouse_pool", "team_a_pool")
        }

    def test_reading_records_no_fallback(self, dag_maker, session):
        resolver = self._build(dag_maker, session, conf={"warehouse_pool": "wh_medium"})
        resolver.run_id = "manual__aip117"
        resolver.session = session

        self._sources(resolver, "bound", pool="wh_small")
        session.flush()

        assert _fallback_events(session) == []

    @pytest.mark.parametrize(
        ("bind", "fix", "expected"),
        [(False, False, False), (True, False, True), (False, True, True)],
        ids=["plain", "bound", "policy-fixed"],
    )
    def test_has_bound_fields(self, dag_maker, session, bind, fix, expected):
        with dag_maker("d", params=pool_params(), session=session) as dag:
            t = EmptyOperator(task_id="t", pool=dag.param("warehouse_pool") if bind else "default_pool")
            if fix:
                t.policy_fixed_fields = ["pool"]
        assert has_bound_fields(dag_maker.serialized_dag) is expected
