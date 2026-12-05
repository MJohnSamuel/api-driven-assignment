# Video Demo Script – Hotel Booking DataOps (target length: 10–12 min)

**Before recording:** log in to Prefect Cloud (`prefect cloud login`) and run `python deploy.py` about 10 minutes
ahead, so 4–5 completed scheduled runs are already on the dashboard. Open VS Code, a terminal, Prefect Cloud
and Postman. Increase the font size in the terminal and VS Code.

Each member presents the part they built.

---

### 1. Introduction (0:00–1:00) – Member 1
- **Show:** report title page.
- **Say:** "We are group <ID>. Our project is a cloud-native DataOps pipeline that analyses hotel booking
  cancellations. About 37% of bookings get cancelled, which costs hotels revenue. We used the Kaggle Hotel
  Booking Demand dataset with 119,390 bookings and 32 columns, orchestrated the pipeline with Prefect Cloud, and
  accessed it through the Prefect REST API."

### 2. Architecture & project structure (1:00–2:00) – Member 1
- **Show:** the architecture diagram, then the folder tree in VS Code.
- **Say:** "Every activity is a Prefect task in the `tasks/` folder. `flows/hotel_pipeline.py` is the main flow,
  `deploy.py` schedules it every 2 minutes, and the `api/` and `postman/` folders cover API access."

### 3. Ingestion & pre-processing code (2:00–4:00) – Members 1 & 2
- **Show:** `tasks/ingest.py`, covering the `@task` decorator, retries and the `validate_data` quality gate.
- **Show:** `tasks/preprocess.py`, covering summary statistics, data types, missing values, `clean_and_impute`
  (children → median, agent → 0 + flag, company dropped, country → mode) and Min-Max normalization.
- **Say** the key numbers: company is 94% missing, agent 13.7%; 182 invalid rows removed; 0 nulls remain afterwards.

### 4. EDA code & results (4:00–6:00) – Member 3
- **Show:** `tasks/eda.py` (Pearson, chi-square + Cramér's V, equal-width/equal-frequency binning, encoding,
  Decision Tree / Random Forest importance).
- **Show:** `outputs/plots`: open the correlation heatmap, cancel rate by deposit type, lead time box plot
  and feature importance.
- **Say:** "Deposit type has the strongest association, with Cramér's V of 0.48. Lead time is the strongest
  numeric predictor: cancellation rises from 12% for short lead times to 57% for long ones. The Random Forest
  reached 86.5% accuracy."

### 5. Run the flow & schedule it (6:00–8:30) – Member 4
- **Terminal:** `python flows/hotel_pipeline.py`. Let the logs scroll, and point out each task finishing as Completed.
- **Show:** `deploy.py` and explain `interval=timedelta(minutes=2)`.
- **Prefect Cloud:**
  1. Deployments → `hotel-dataops-every-2-min`: point out the "Every 2 minutes" schedule and the tags.
  2. Runs: a list of completed runs about 2 minutes apart. Wait for, or point at, the next scheduled run.
  3. Open one run: the task graph/timeline with all 15 tasks, the Logs tab and the Artifacts tab (run-summary
     markdown and feature-importance table).
  4. Dashboard home page: flow run activity chart.

### 6. API access (8:30–11:00) – Member 4
- **Terminal:** `python api/prefect_api_client.py`. Point out the `[200]` status codes and the details:
  deployment, flow, flow runs, run counts, task runs, logs, work pools, artifacts. Point out the `[404]` negative test.
- **Browser:** open `outputs/api_dashboard.html`.
- **Postman:** show the environment (base_url, with the API key hidden), then run requests 1, 3 and 5 one by one,
  showing the body, the status 200 and the Test Results tab. Then run 10 (404), 11 (422) and 12 (401).
  Finish with **Collection Runner → Run**: all tests pass.

### 7. Wrap-up (11:00–12:00) – any member
- **Say:** the main insights (deposit policy, lead time, engaged guests cancel less). Then: "The pipeline runs
  automatically every two minutes on Prefect Cloud, is monitored through logs and artifacts, and is fully
  accessible through REST APIs."
- Stop `deploy.py` with Ctrl+C, or pause the schedule in the UI, so it doesn't keep running.

**Do not show your API key on screen.** In Postman, mark it as a secret type. In the terminal, set it before you start recording.
