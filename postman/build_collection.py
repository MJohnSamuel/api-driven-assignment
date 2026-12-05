"""Generates the Postman collection + environment for testing the Prefect REST API.
Run: python postman/build_collection.py"""
import json
from pathlib import Path

HERE = Path(__file__).parent


def test(code, extra=""):
    return [{
        "listen": "test",
        "script": {"type": "text/javascript", "exec": [
            f'pm.test("Status code is {code}", function () {{ pm.response.to.have.status({code}); }});',
            'pm.test("Response time < 3000 ms", function () { pm.expect(pm.response.responseTime).to.be.below(3000); });',
            *([extra] if extra else []),
        ]}}]


def req(name, method, path, body=None, code=200, extra="", auth=True, desc=""):
    headers = [{"key": "Content-Type", "value": "application/json"}]
    r = {
        "name": name,
        "event": test(code, extra),
        "request": {
            "method": method,
            "header": headers,
            "url": {"raw": "{{base_url}}" + path, "host": ["{{base_url}}"],
                    "path": [p for p in path.strip("/").split("/")]},
            "description": desc,
        },
    }
    if not auth:
        r["request"]["auth"] = {"type": "noauth"}
    if body is not None:
        r["request"]["body"] = {"mode": "raw", "raw": json.dumps(body, indent=2),
                                "options": {"raw": {"language": "json"}}}
    return r


save_dep = ('pm.test("Deployment has schedule", function () { var j = pm.response.json(); '
            'pm.expect(j.schedules.length).to.be.above(0); '
            'pm.environment.set("deployment_id", j.id); pm.environment.set("flow_id", j.flow_id); });')
save_run = ('pm.test("Returns a list of runs", function () { var j = pm.response.json(); '
            'pm.expect(j).to.be.an("array"); if (j.length) { pm.environment.set("flow_run_id", j[0].id); } });')

items = [
    req("1. Get deployment by name", "GET",
        "/deployments/name/{{flow_name}}/{{deployment_name}}", extra=save_dep,
        desc="Deployment details: id, schedule (120 s), tags, status, version."),
    req("2. Get flow details", "GET", "/flows/{{flow_id}}",
        extra='pm.test("Flow name matches", function () { pm.expect(pm.response.json().name).to.eql(pm.environment.get("flow_name")); });',
        desc="Flow details: id, name, created timestamp."),
    req("3. List recent flow runs", "POST", "/flow_runs/filter", {
        "deployments": {"id": {"any_": ["{{deployment_id}}"]}},
        "flow_runs": {"state": {"type": {"not_any_": ["SCHEDULED", "PENDING"]}}},
        "sort": "START_TIME_DESC", "limit": 10}, extra=save_run,
        desc="Flow runs: name, state, start time, total_run_time."),
    req("4. Get one flow run", "GET", "/flow_runs/{{flow_run_id}}",
        desc="Single flow run with state details."),
    req("5. Task runs of a flow run", "POST", "/task_runs/filter", {
        "flow_runs": {"id": {"any_": ["{{flow_run_id}}"]}},
        "sort": "EXPECTED_START_TIME_ASC", "limit": 50},
        desc="Every task (ingest, preprocess, EDA, plots) with its state and duration."),
    req("6. Count completed runs", "POST", "/flow_runs/count", {
        "deployments": {"id": {"any_": ["{{deployment_id}}"]}},
        "flow_runs": {"state": {"type": {"any_": ["COMPLETED"]}}}},
        desc="Reliability metric: number of successful runs."),
    req("7. Logs of a flow run", "POST", "/logs/filter", {
        "logs": {"flow_run_id": {"any_": ["{{flow_run_id}}"]}},
        "sort": "TIMESTAMP_ASC", "limit": 50}, desc="Pipeline log lines."),
    req("8. List work pools", "POST", "/work_pools/filter", {}),
    req("9. Latest artifacts", "POST", "/artifacts/latest/filter", {"limit": 10},
        desc="Run summary (markdown) and feature-importance (table) artifacts."),
    req("10. NEGATIVE - unknown deployment (404)", "GET",
        "/deployments/00000000-0000-0000-0000-000000000000", code=404),
    req("11. NEGATIVE - invalid request body (422)", "POST", "/flow_runs/filter",
        {"limit": "ten"}, code=422, desc="Validation error: limit must be an integer."),
    req("12. NEGATIVE - no API key (401, Prefect Cloud only)", "GET",
        "/deployments/name/{{flow_name}}/{{deployment_name}}", code=401, auth=False),
]

collection = {
    "info": {
        "name": "Hotel DataOps - Prefect REST API",
        "description": "Assignment 1, Sub-Objective 2: retrieve application details "
                       "(deployment, flow, flow runs, task runs, logs, work pools, artifacts) "
                       "from the Prefect REST API. Run requests 1-3 first: they store ids "
                       "into the environment.",
        "schema": "https://schema.getpostman.com/json/collection/v2.1.0/collection.json",
    },
    "auth": {"type": "bearer", "bearer": [{"key": "token", "value": "{{api_key}}", "type": "string"}]},
    "item": items,
}

environment = {
    "name": "Prefect Cloud - Hotel DataOps",
    "values": [
        {"key": "base_url", "value": "https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>", "enabled": True},
        {"key": "api_key", "value": "<YOUR_PREFECT_API_KEY>", "type": "secret", "enabled": True},
        {"key": "flow_name", "value": "hotel-booking-dataops-flow", "enabled": True},
        {"key": "deployment_name", "value": "hotel-dataops-every-2-min", "enabled": True},
        {"key": "deployment_id", "value": "", "enabled": True},
        {"key": "flow_id", "value": "", "enabled": True},
        {"key": "flow_run_id", "value": "", "enabled": True},
    ],
}

(HERE / "Hotel_DataOps_Prefect_API.postman_collection.json").write_text(json.dumps(collection, indent=2))
(HERE / "Prefect_Cloud.postman_environment.json").write_text(json.dumps(environment, indent=2))
print("Postman collection and environment written to", HERE)
