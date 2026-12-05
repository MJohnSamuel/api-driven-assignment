# Hotel Booking Cancellation – Cloud-native DataOps Pipeline (Prefect Cloud)

AIMLCZG549 API-driven Cloud Native Solutions, Assignment I

**Business problem:** About 37% of hotel bookings get cancelled. That leaves rooms empty and costs revenue. The pipeline profiles the
[Kaggle Hotel Booking Demand dataset](https://www.kaggle.com/datasets/jessemostipak/hotel-booking-demand)
(119,390 bookings, 32 columns) and finds out which factors drive cancellations. Every 2 minutes it runs automatically on
Prefect Cloud, and its logs, task states and run summaries show up on the Cloud dashboard.

## Project structure
```
hotel-dataops/
├── data/raw/hotel_bookings.csv      # Kaggle dataset (auto-downloaded if missing)
├── tasks/                           # one Prefect @task per activity
│   ├── ingest.py                    # 1.2 ingestion + data-quality gate
│   ├── preprocess.py                # 1.3 summary stats, dtypes, missing values, imputation, normalization
│   ├── eda.py                       # 1.4 correlation, chi-square, binning, encoding, feature importance
│   ├── visualize.py                 # 1.4 univariate + bivariate charts
│   ├── report.py                    # monitoring: Prefect artifacts + run history
│   └── logging_utils.py             # logs to Prefect Cloud AND logs/pipeline.log
├── flows/hotel_pipeline.py          # main @flow (orchestrates all tasks)
├── deploy.py                        # 1.5 deployment scheduled every 2 minutes (flow.serve)
├── prefect.yaml                     # alternative: work-pool deployment
├── api/prefect_api_client.py        # 2.x reads app details from the Prefect REST API
├── postman/                         # 2.3 Postman collection + environment
├── outputs/plots | reports          # generated each run
└── .github/workflows/main.yaml      # CI (GitHub Actions)
```

## 1. Setup
```bash
python -m venv .venv
# Windows: .venv\Scripts\activate      macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
```

## 2. Connect to Prefect Cloud
1. Create a free account at https://app.prefect.cloud and a workspace.
2. `prefect cloud login` (pick "Log in with a web browser"), **or** create an API key
   (profile icon → API keys) and run `prefect cloud login -k <API_KEY>`.
3. Check it: `prefect config view` should show `PREFECT_API_URL=https://api.prefect.cloud/api/accounts/.../workspaces/...`

## 3. Run once
```bash
python flows/hotel_pipeline.py
```
Open Prefect Cloud → **Runs**, then open the run to see the task graph, the logs and the artifacts.

## 4. Schedule every 2 minutes
```bash
python deploy.py
```
Keep this terminal open. Prefect Cloud → **Deployments → hotel-dataops-every-2-min** shows the 2-minute
schedule, and a new run starts every 120 s. Stop it with Ctrl+C. You can also pause the schedule in the UI.

*Alternative (work pool, as in the webinar):*
```bash
prefect work-pool create hotel-dataops-pool --type process
prefect deploy --all
prefect worker start --pool hotel-dataops-pool
```

## 5. Application details via API
```bash
# Windows PowerShell
$env:PREFECT_API_URL="https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>"
$env:PREFECT_API_KEY="pnu_..."
python api/prefect_api_client.py
```
(If you are logged in with `prefect cloud login`, the script reads these values from your profile.)

The script fetches the **deployment, flow, recent flow runs, run counts by state, task runs, logs,
work pools and artifacts**. It prints each one with its HTTP status code, saves the raw JSON to
`outputs/api_responses/`, and writes `outputs/api_dashboard.html`.

## 6. Postman
Import `postman/Hotel_DataOps_Prefect_API.postman_collection.json` and
`postman/Prefect_Cloud.postman_environment.json`. Fill in `base_url` and `api_key` in the environment, select
the environment, and run requests 1 → 12 in order (1–3 save ids for the later requests). You can also use the
Collection Runner. Every request has tests for the status code (200 / 404 / 422 / 401) and the response time.

## Finding account and workspace IDs
They are in the browser URL when you are in Prefect Cloud:
`https://app.prefect.cloud/account/<ACCOUNT_ID>/workspace/<WORKSPACE_ID>/dashboard`
