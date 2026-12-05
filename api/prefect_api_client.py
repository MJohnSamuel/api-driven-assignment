"""Sub-Objective 2: read application details from the Prefect REST API.

Works with Prefect Cloud or a local Prefect server.

    # Prefect Cloud (values from `prefect config view` or the Cloud UI)
    set PREFECT_API_URL=https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>
    set PREFECT_API_KEY=pnu_xxxxxxxxxxxxxxxx
    python api/prefect_api_client.py

Each response is printed with its HTTP status code, saved as JSON under
outputs/api_responses/, and collected into outputs/api_dashboard.html.
"""
import html
import json
import os
import sys
from datetime import datetime
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "outputs" / "api_responses"
OUT_DIR.mkdir(parents=True, exist_ok=True)

FLOW_NAME = "hotel-booking-dataops-flow"
DEPLOYMENT_NAME = os.getenv("DEPLOYMENT_NAME", "hotel-dataops-every-2-min")


def _settings():
    url = os.getenv("PREFECT_API_URL")
    key = os.getenv("PREFECT_API_KEY")
    if not url:  # fall back to the active Prefect profile
        try:
            from prefect.settings import PREFECT_API_KEY, PREFECT_API_URL
            url = PREFECT_API_URL.value()
            k = PREFECT_API_KEY.value()
            if k is not None and not key:
                key = k.get_secret_value() if hasattr(k, "get_secret_value") else k
        except Exception:
            pass
    if not url:
        sys.exit("PREFECT_API_URL is not set. Run `prefect cloud login` or export it.")
    return url.rstrip("/"), key


BASE, KEY = _settings()
HEADERS = {"Content-Type": "application/json"}
if KEY:
    HEADERS["Authorization"] = f"Bearer {KEY}"

results = []  # (title, method, path, status, payload)


def call(title, method, path, body=None):
    r = requests.request(method, f"{BASE}{path}", headers=HEADERS,
                         json=body, timeout=30)
    print(f"\n[{r.status_code}] {method} {path}  ->  {title}")
    try:
        payload = r.json()
    except ValueError:
        payload = r.text
    fname = title.lower().replace(" ", "_").replace("/", "_") + ".json"
    (OUT_DIR / fname).write_text(json.dumps(
        {"request": {"method": method, "url": f"{BASE}{path}", "body": body},
         "status_code": r.status_code, "response": payload}, indent=2, default=str))
    results.append((title, method, path, r.status_code, payload))
    return r.status_code, payload


def secs(run):
    return round(run.get("total_run_time") or 0, 1)


def main():
    print(f"Prefect API: {BASE}")

    # 1. Deployment details
    code, dep = call("Deployment details", "GET",
                     f"/deployments/name/{FLOW_NAME}/{DEPLOYMENT_NAME}")
    if code != 200:
        sys.exit("Deployment not found. Is deploy.py running and is the name correct?")
    sched = dep.get("schedules") or []
    interval = sched[0]["schedule"].get("interval") if sched else None
    print(f"  id={dep['id']}\n  name={dep['name']}  version={dep.get('version')}"
          f"\n  status={dep.get('status')}  paused={dep.get('paused')}"
          f"\n  schedule interval={interval} s  tags={dep.get('tags')}"
          f"\n  work_pool={dep.get('work_pool_name')}  created={dep.get('created')}")

    # 2. Flow details
    code, fl = call("Flow details", "GET", f"/flows/{dep['flow_id']}")
    print(f"  flow id={fl['id']}  name={fl['name']}  created={fl['created']}")

    # 3. Recent flow runs of this deployment
    code, runs = call("Recent flow runs", "POST", "/flow_runs/filter", {
        "deployments": {"id": {"any_": [dep["id"]]}},
        "flow_runs": {"state": {"type": {"not_any_": ["SCHEDULED", "PENDING"]}}},
        "sort": "START_TIME_DESC", "limit": 10})
    for r in runs:
        print(f"  {r['name']:<22} {r['state_type']:<10} start={r.get('start_time')}  "
              f"duration={secs(r)} s")

    # 4. Flow-run counts by state (reliability)
    counts = {}
    for st in ["COMPLETED", "FAILED", "RUNNING", "SCHEDULED", "CRASHED"]:
        _, n = call(f"Flow run count {st.lower()}", "POST", "/flow_runs/count", {
            "deployments": {"id": {"any_": [dep["id"]]}},
            "flow_runs": {"state": {"type": {"any_": [st]}}}})
        counts[st] = n
    print(f"  run counts: {counts}")

    # 5. Task runs of the most recent completed flow run
    done = [r for r in runs if r["state_type"] == "COMPLETED"]
    if done:
        latest = done[0]
        _, tasks = call("Task runs of latest flow run", "POST", "/task_runs/filter", {
            "flow_runs": {"id": {"any_": [latest["id"]]}},
            "sort": "EXPECTED_START_TIME_ASC", "limit": 50})
        for t in tasks:
            print(f"  {t['name']:<30} {t['state_type']:<10} {secs(t)} s")

        # 6. Logs of that run
        _, logs = call("Logs of latest flow run", "POST", "/logs/filter", {
            "logs": {"flow_run_id": {"any_": [latest["id"]]}},
            "sort": "TIMESTAMP_ASC", "limit": 15})
        for lg in logs[:5]:
            print(f"  {lg['timestamp']}  {lg['message'][:90]}")

    # 7. Work pools
    _, pools = call("Work pools", "POST", "/work_pools/filter", {})
    for p in pools:
        print(f"  pool={p['name']}  type={p['type']}  status={p.get('status')}")

    # 8. Artifacts published by the pipeline
    _, arts = call("Latest artifacts", "POST", "/artifacts/latest/filter", {"limit": 10})
    for a in arts:
        print(f"  artifact key={a.get('key')}  type={a.get('type')}  updated={a.get('updated')}")

    # Negative test: unknown deployment -> expect 404
    call("Negative test unknown deployment", "GET",
         "/deployments/00000000-0000-0000-0000-000000000000")

    write_dashboard(dep, fl, runs, counts)


def write_dashboard(dep, fl, runs, counts):
    rows = "".join(
        f"<tr><td>{html.escape(r['name'])}</td><td class='{r['state_type']}'>{r['state_type']}</td>"
        f"<td>{r.get('start_time') or r.get('expected_start_time')}</td><td>{secs(r)}</td></tr>"
        for r in runs)
    calls = "".join(
        f"<tr><td>{html.escape(t)}</td><td>{m}</td><td><code>{html.escape(p)}</code></td>"
        f"<td class='{'ok' if 200 <= s < 300 else 'bad'}'>{s}</td></tr>"
        for t, m, p, s, _ in results)
    sched = dep.get("schedules") or [{}]
    interval = (sched[0].get("schedule") or {}).get("interval")
    page = f"""<!DOCTYPE html><html><head><meta charset="utf-8">
<title>Hotel DataOps: Prefect API details</title><style>
body{{font-family:Segoe UI,Arial,sans-serif;margin:32px;color:#222}}
h1{{font-size:22px}} h2{{font-size:17px;margin-top:28px}}
.cards{{display:flex;gap:14px;flex-wrap:wrap}}
.card{{border:1px solid #ddd;border-radius:8px;padding:12px 16px;min-width:180px}}
.card b{{display:block;font-size:12px;color:#666;font-weight:600}}
table{{border-collapse:collapse;font-size:13px}} td,th{{border:1px solid #ddd;padding:5px 9px;text-align:left}}
th{{background:#f4f4f4}} .COMPLETED,.ok{{color:#1a7f37}} .FAILED,.CRASHED,.bad{{color:#c62828}}
</style></head><body>
<h1>Hotel Booking DataOps: application details via Prefect REST API</h1>
<p>Retrieved {datetime.now():%Y-%m-%d %H:%M:%S} from <code>{html.escape(BASE)}</code></p>
<div class="cards">
<div class="card"><b>Flow</b>{html.escape(fl['name'])}<br><small>{fl['id']}</small></div>
<div class="card"><b>Deployment</b>{html.escape(dep['name'])}<br><small>{dep['id']}</small></div>
<div class="card"><b>Schedule</b>every {interval} s<br><small>status: {dep.get('status')}, paused: {dep.get('paused')}</small></div>
<div class="card"><b>Work pool</b>{dep.get('work_pool_name')}</div>
<div class="card"><b>Run counts</b>{' · '.join(f'{k.title()}: {v}' for k, v in counts.items())}</div>
</div>
<h2>Recent flow runs</h2><table><tr><th>Run</th><th>State</th><th>Start</th><th>Duration (s)</th></tr>{rows}</table>
<h2>API calls made</h2><table><tr><th>Detail</th><th>Method</th><th>Endpoint</th><th>HTTP status</th></tr>{calls}</table>
</body></html>"""
    out = ROOT / "outputs" / "api_dashboard.html"
    out.write_text(page, encoding="utf-8")
    print(f"\nDashboard written to {out}")


if __name__ == "__main__":
    main()
