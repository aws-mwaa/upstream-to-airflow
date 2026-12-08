#!/usr/bin/env bash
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
#
# AIP-117 demo steps against `breeze start-airflow`. Run from the host: ./dev/aip117_demo/demo.sh <step>
set -euo pipefail

API="${AIRFLOW_API:-http://localhost:28080}"
# The event name run_scheduling.py writes when a task instance falls back to a Dag version's default.
FALLBACK_EVENT="bound value fallback"
DAGS="aip117_regional_sync aip117_daily_load aip117_fan_out aip117_decorated aip117_priority aip117_backfill_slots aip117_version_fallback"

token() {
    curl -sf -X POST "${API}/auth/token" -H 'Content-Type: application/json' \
        -d '{"username": "admin", "password": "admin"}' |
        python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])'
}

# A request whose response is part of the step: prints the request, the body and the HTTP status.
call() {
    local method=$1 path=$2 body=${3:-}
    echo "> ${method} ${path} ${body}" >&2
    curl -s -X "${method}" "${API}/api/v2${path}" \
        -H "Authorization: Bearer ${TOKEN}" -H 'Content-Type: application/json' \
        ${body:+-d "${body}"} -w '\n< HTTP %{http_code}\n'
}

# A read whose JSON body is parsed by the step; extra arguments go to curl, such as --data-urlencode.
get() {
    local path=$1
    shift
    curl -sf -G "${API}/api/v2${path}" -H "Authorization: Bearer ${TOKEN}" "$@"
}

trigger() {
    local body='{"logical_date": null}'
    if [ -n "${2:-}" ]; then
        body="{\"logical_date\": null, \"conf\": $2}"
    fi
    call POST "/dags/$1/dagRuns" "${body}"
}

# Midnight UTC a number of days ago, with BSD or GNU date.
days_ago() {
    date -u -v-"$1"d +%Y-%m-%dT00:00:00Z 2>/dev/null || date -u -d "-$1 days" +%Y-%m-%dT00:00:00Z
}

latest_run() {
    get "/dags/$1/dagRuns" --data-urlencode order_by=-run_after --data-urlencode limit=1 |
        python3 -c 'import json, sys; runs = json.load(sys.stdin)["dag_runs"]; print(runs[0]["dag_run_id"] if runs else "")'
}

TOKEN=${AIRFLOW_TOKEN:-$(token)}

case "${1:-}" in
setup)
    # wh_xlarge, listed by aip117_regional_sync, is left out on purpose.
    for pool in wh_small:2 wh_large:16 etl_pool:2 backfill_pool:2; do
        call POST /pools "{\"name\": \"${pool%:*}\", \"slots\": ${pool#*:}}" >/dev/null
    done
    for dag in ${DAGS}; do
        call PATCH "/dags/${dag}" '{"is_paused": false}' >/dev/null
    done
    get /pools | python3 -c '
import json, sys
for pool in json.load(sys.stdin)["pools"]:
    print("{name:16} slots={slots}".format(**pool))
'
    ;;
trigger-small | trigger-large | trigger-xlarge)
    trigger aip117_regional_sync "{\"warehouse_pool\": \"wh_${1#trigger-}\"}"
    ;;
trigger-bad-conf)
    # Not in the param's enum: rejected like any invalid conf.
    trigger aip117_regional_sync '{"warehouse_pool": "default_pool"}'
    ;;
trigger-fan)
    trigger aip117_fan_out '{"warehouse_pool": "wh_large"}'
    ;;
trigger-decorated)
    trigger aip117_decorated '{"warehouse_pool": "wh_large"}'
    ;;
trigger-priority)
    # Without a number the run has no conf and load gets the param's default.
    if [ -n "${2:-}" ]; then
        trigger aip117_priority "{\"priority\": $2}"
    else
        trigger aip117_priority
    fi
    ;;
trigger-fallback)
    trigger aip117_version_fallback '{"warehouse_pool": "wh_large"}'
    ;;
clear-on-latest)
    # Clear a task of the Dag's latest run, onto the latest Dag version.
    dag=${2:-aip117_version_fallback}
    task=${3:-load}
    run=$(latest_run "${dag}")
    [ -n "${run}" ] || { echo "no runs of ${dag}"; exit 1; }
    call POST "/dags/${dag}/clearTaskInstances" \
        "{\"dry_run\": false, \"dag_run_id\": \"${run}\", \"task_ids\": [\"${task}\"], \"only_failed\": false, \"run_on_latest_version\": true}"
    ;;
backfill)
    call POST /backfills \
        "{\"dag_id\": \"aip117_daily_load\", \"from_date\": \"$(days_ago 6)\", \"to_date\": \"$(days_ago 1)\", \"max_active_runs\": 6}"
    ;;
trigger-slots)
    # A run in the past for backfill-reprocess to find, in the 2-slot pool.
    call POST /dags/aip117_backfill_slots/dagRuns \
        "{\"logical_date\": \"$(days_ago 3)\", \"conf\": {\"warehouse_pool\": \"wh_small\"}}"
    ;;
backfill-reprocess)
    # Reprocesses the run of trigger-slots. With a pool as argument the backfill has that conf.
    conf=null
    if [ -n "${2:-}" ]; then
        conf="{\"warehouse_pool\": \"$2\"}"
    fi
    call POST /backfills \
        "{\"dag_id\": \"aip117_backfill_slots\", \"from_date\": \"$(days_ago 4)\", \"to_date\": \"$(days_ago 2)\", \"max_active_runs\": 3, \"reprocess_behavior\": \"completed\", \"dag_run_conf\": ${conf}}"
    ;;
backfill-runs)
    # The runs of the latest backfill of a Dag, with the reason for each one it did not create.
    dag=${2:-aip117_backfill_slots}
    backfill=$(get /backfills --data-urlencode "dag_id=${dag}" --data-urlencode order_by=-id --data-urlencode limit=1 |
        python3 -c 'import json, sys; b = json.load(sys.stdin)["backfills"]; print(b[0]["id"] if b else "")')
    [ -n "${backfill}" ] || { echo "no backfills of ${dag}"; exit 0; }
    echo "backfill: ${backfill}"
    get "/backfills/${backfill}/dag_runs" | python3 -c '
import json, sys
for run in json.load(sys.stdin)["backfill_dag_runs"]:
    print("{logical_date} {dag_run_id} {exception_reason}".format(**run))
'
    ;;
sources)
    # Where the bound values of one task instance of the latest run came from.
    dag=${2:-aip117_regional_sync}
    task=${3:-us_east.load_orders}
    run=$(latest_run "${dag}")
    [ -n "${run}" ] || { echo "no runs of ${dag}"; exit 0; }
    get "/dags/${dag}/dagRuns/${run}/taskInstances/${task}${4:+/$4}" | python3 -c '
import json, sys
ti = json.load(sys.stdin)
print("{task_id} {map_index} pool={pool} slots={pool_slots} weight={priority_weight} queue={queue}".format(**ti))
for bound in ti["bound_fields"]:
    print("    {field:16} {source:14} param={param} resolved={resolved_value}".format(**bound))
'
    ;;
tis)
    # Effective values per task instance of the latest run of a Dag.
    dag=${2:-aip117_regional_sync}
    run=$(latest_run "${dag}")
    [ -n "${run}" ] || { echo "no runs of ${dag}"; exit 0; }
    echo "run: ${run}"
    get "/dags/${dag}/dagRuns/${run}/taskInstances" --data-urlencode limit=100 | python3 -c '
import json, sys
tis = json.load(sys.stdin)["task_instances"]
for ti in sorted(tis, key=lambda t: (t["task_id"], t["map_index"])):
    version = (ti["dag_version"] or {}).get("version_number")
    print(
        "{task_id:26} {map_index:>3} pool={pool:14} slots={pool_slots} weight={priority_weight:<4} "
        "queue={queue} v{version} {state}".format(version=version, **ti)
    )
'
    ;;
weights)
    # priority_weight of every task instance, one line per run, oldest run first.
    dag=${2:-aip117_priority}
    runs=$(get "/dags/${dag}/dagRuns" --data-urlencode order_by=run_after --data-urlencode limit=20)
    tis=$(get "/dags/${dag}/dagRuns/~/taskInstances" --data-urlencode limit=200)
    RUNS=${runs} TIS=${tis} python3 -c '
import collections, json, os
weights = collections.defaultdict(dict)
for ti in json.loads(os.environ["TIS"])["task_instances"]:
    weights[ti["dag_run_id"]][ti["task_id"]] = ti["priority_weight"]
for run in json.loads(os.environ["RUNS"])["dag_runs"]:
    tasks = sorted(weights[run["dag_run_id"]].items(), key=lambda item: -(item[1] or 0))
    conf = json.dumps(run["conf"] or {})
    print("{:44} conf={:18} {}".format(run["dag_run_id"], conf, "  ".join(f"{t}={w}" for t, w in tasks)))
'
    ;;
pools-by-run)
    # Which pools each run of a Dag used; run IDs start with the run type.
    dag=${2:-aip117_daily_load}
    get "/dags/${dag}/dagRuns/~/taskInstances" --data-urlencode limit=200 | python3 -c '
import collections, json, sys
by_run = collections.defaultdict(set)
for ti in json.load(sys.stdin)["task_instances"]:
    by_run[ti["dag_run_id"]].add(ti["pool"])
for run, pools in sorted(by_run.items()):
    print("{:58} {}".format(run, ", ".join(sorted(pools))))
'
    ;;
bindings)
    # What each task of a Dag binds, from the task API.
    dag=${2:-aip117_regional_sync}
    get "/dags/${dag}/tasks" | python3 -c '
import json, sys
for task in json.load(sys.stdin)["tasks"]:
    for binding in task["bindings"]:
        if binding["source"] == "param":
            source = "dag.param({!r})".format(binding["param"])
        elif binding["source"] == "run_type":
            source = "by_run_type({})".format(binding["run_types"])
        else:
            source = "fixed by cluster policy"
        if binding.get("minimum") is not None:
            values = "{}..{}".format(binding["minimum"], binding["maximum"])
        else:
            values = ", ".join(map(str, binding.get("allowed_values") or []))
        print("{:26} {:16} {} {}".format(task["task_id"], binding["field"], source, values))
'
    ;;
fallback-events)
    get /eventLogs --data-urlencode "event=${FALLBACK_EVENT}" --data-urlencode order_by=-when \
        --data-urlencode limit=20 | python3 -c '
import json, sys
events = json.load(sys.stdin)["event_logs"]
if not events:
    print("no fallback events")
for event in events:
    print("{when} {dag_id} {run_id} {task_id}\n    {extra}".format(**event))
'
    ;;
*)
    cat >&2 <<EOF
usage: $0 <step>
  setup
  trigger-small | trigger-large | trigger-xlarge | trigger-bad-conf
  trigger-fan | trigger-decorated | trigger-priority [N] | trigger-fallback
  backfill | trigger-slots | backfill-reprocess [pool] | backfill-runs [dag_id]
  clear-on-latest [dag_id task_id]
  tis [dag_id] | weights [dag_id] | pools-by-run [dag_id] | bindings [dag_id] | fallback-events
  sources [dag_id task_id [map_index]]
EOF
    exit 1
    ;;
esac
