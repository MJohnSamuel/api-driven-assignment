# Video Demo Script – Hotel Booking DataOps (target length: 12 min)

Four members, four parts. Each part has a **Show** list (what is on screen) and a **Say** script (what to speak).
The Say text is written to be read aloud. Put it in your own words. Replace `<ID>` with the group number and
the member placeholders with real names.

| Part | Member | Covers | Time |
|---|---|---|---|
| A | Member 1 | Intro, business problem, architecture, ingestion, pre-processing (1.1 to 1.3) | 0:00 – 3:45 |
| B | Member 2 | EDA and charts (1.4) | 3:45 – 6:45 |
| C | Member 3 | DataOps: run the flow, 2-minute schedule, Prefect Cloud dashboard (1.5) | 6:45 – 9:30 |
| D | Member 4 | API access, Postman, wrap-up (Part 2) | 9:30 – 12:15 |

**Before recording (Member 3 does this on the machine that records):**
- Run `prefect cloud login`, then start `python deploy.py` about 10 minutes ahead, so 4 to 5 completed scheduled runs are already on the dashboard.
- Open VS Code, a terminal, Prefect Cloud and Postman. Increase the font size in the terminal and VS Code.
- Check the key numbers in this script against the latest run (`outputs/reports/` and the Prefect run summary). Fix any that differ.

**Do not show your API key on screen.** In Postman, mark it as a secret type. In the terminal, set it before you start recording.

---

## Part A – Member 1 (0:00 – 3:45)

### A1. Introduction and business problem (0:00 – 1:15)
**Show:** the report title page, then the Kaggle dataset page.

**Say:**
"Hello, we are group <ID>, and I am <Member 1>. My teammates are <Member 2>, <Member 3> and <Member 4>.
Our project is a cloud-based data pipeline for hotel bookings.

The business problem is cancellations. About 37 percent of hotel bookings get cancelled, so rooms sit empty and the hotel loses revenue. The hotel wants to know which factors push guests to cancel.

We used the Kaggle Hotel Booking Demand dataset. It has 119,390 bookings and 32 columns, such as lead time, deposit type, price and the country of the guest. The target column is `is_canceled`, which is 1 if the booking was cancelled and 0 if not.

We built the pipeline with Prefect, which is a workflow tool. It runs automatically every 2 minutes on Prefect Cloud, and we read its details through the Prefect REST API."

### A2. Architecture and project structure (1:15 – 2:00)
**Show:** the architecture diagram (`docs/architecture.png`), then the folder tree in VS Code.

**Say:**
"Here is how the project is organised. Every activity is a Prefect task, and the tasks live in the `tasks` folder: ingest, preprocess, eda, visualize and report. The main flow in `flows/hotel_pipeline.py` calls them in order. `deploy.py` schedules the flow every 2 minutes. The `api` and `postman` folders are for API access, which Member 4 will show at the end."

### A3. Ingestion and validation (2:00 – 2:50)
**Show:** `tasks/ingest.py`.

**Say:**
"This is ingestion. The `@task` decorator makes this function a Prefect task, so every run is tracked and logged. It also has `retries=2`, so if the download fails Prefect waits 10 seconds and tries again.

The dataset marks missing values with the text 'NULL', so we tell pandas to treat that as missing.

Right after loading we run `validate_data`. It is a quality gate. It checks that the key columns exist, that there are more than 10,000 rows and that the target only has 0 and 1. If one of these fails, the pipeline stops, so we never analyse bad data."

### A4. Pre-processing (2:50 – 3:45)
**Show:** `tasks/preprocess.py`.

**Say:**
"Pre-processing has five tasks. The first three inspect the data: summary statistics, data types, and a missing values check. The data has two big gaps: `company` is about 94 percent missing, and `agent` is about 13.7 percent.

Then `clean_and_impute` fills the gaps. Children gets the median. Agent gets 0, with a flag column `has_agent`, because a blank there means the booking had no agent. Company is almost all blank, so we drop it and keep a `has_company` flag. Country gets the most common value. We also remove 182 invalid rows, such as bookings with no guests, and after that no nulls remain.

Last, `normalize_data` rescales the numeric columns to the range 0 to 1, so large columns like price do not outweigh small ones. Now I will hand over to <Member 2> for the analysis."

---

## Part B – Member 2 (3:45 – 6:45)

### B1. EDA code (3:45 – 5:15)
**Show:** `tasks/eda.py`.

**Say:**
"Hi, I am <Member 2>. I will cover exploratory data analysis, where we look for what drives cancellations.
There are five tasks.

First, numeric correlation. This is Pearson's r, a number from minus 1 to plus 1 that shows how strongly a
numeric column moves with cancellation.

Second, categorical correlation. Text columns cannot use Pearson, so we use a chi-square test, which tells us whether a link exists, and Cramér's V, which scores how strong it is from 0 to 1.

Third, binning. We group lead time two ways, equal-width and equal-frequency, and we group price into bands. Then we check the cancellation rate in each group.

Fourth, encoding. We turn text columns into numbers: one-hot for columns like meal and deposit type, a simple 1 or 0 for hotel type, and frequency encoding for country, because it has around 178 values.

Fifth, feature importance. We train a decision tree and a random forest on a sample and see which columns they rely on most. We removed the columns that reveal the outcome, so the ranking is honest."

### B2. Charts and findings (5:15 – 6:45)
**Show:** `outputs/plots`: the correlation heatmap, cancel rate by deposit type, the lead time box plot and the feature importance chart.

**Say:**
"The `visualize` task makes 13 charts. Six look at one column at a time, and seven compare two columns.

This heatmap shows the correlation between every pair of numeric columns. Red and blue mean stronger links.

Here is cancellation rate by deposit type. Deposit type is the strongest categorical factor, with a Cramér's V of 0.48.

This box plot compares lead time for cancelled and kept bookings. Lead time is the strongest numeric
predictor: the cancellation rate rises from 12 percent for short lead times to 57 percent for long ones.

And this is the feature importance from the random forest. The model reached about 86.5 percent accuracy, so these columns carry real signal. Over to <Member 3> to show how this runs automatically."

---

## Part C – Member 3 (6:45 – 9:30)

### C1. Run the flow (6:45 – 7:45)
**Show:** `flows/hotel_pipeline.py`, then the terminal.

**Say:**
"Hi, I am <Member 3>. I will show how the pipeline runs and how it is automated.

This is the main flow. The `@flow` decorator tells Prefect this function is a pipeline. Inside it, the tasks are called in order: ingestion, pre-processing, EDA, charts, and finally the run report.

I will run it once from the terminal with `python flows/hotel_pipeline.py`."

**Terminal:** run the command. Let the logs scroll and point out each task finishing as Completed.

**Say (while it runs):** "You can see each task finish. The logs show what each step did, for example how many values were imputed."

### C2. Scheduling (7:45 – 8:15)
**Show:** `deploy.py`.

**Say:**
"This is the scheduling. We call `serve` on the flow with `interval=timedelta(minutes=2)`. That one line
makes Prefect start a new run every 2 minutes. This terminal process has to stay open, because it executes each run, and Prefect Cloud holds the schedule and records the results."

### C3. Prefect Cloud dashboard (8:15 – 9:30)
**Show:** Prefect Cloud in the browser.

**Say, step by step:**
1. **Deployments, `hotel-dataops-every-2-min`:** "Here is our deployment. The schedule says every 2 minutes, and these are the tags we set."
2. **Runs:** "These are the scheduled runs. They are about 2 minutes apart, and all of them completed." Wait for, or point at, the next scheduled run.
3. **Open one run:** "In a single run we can see the task graph with all 15 tasks, and the Logs tab with every message. The Artifacts tab shows the run summary and the feature importance table."
4. **Dashboard home:** "And the home page shows run activity over time. This is the monitoring part of the
   pipeline. Now <Member 4> will show how we read all of this through APIs."

---

## Part D – Member 4 (9:30 – 12:15)

### D1. API client script (9:30 – 10:30)
**Show:** the terminal, then `outputs/api_dashboard.html` in the browser.

**Say:**
"Hi, I am <Member 4>. The second part of the assignment is API access. Prefect Cloud has built-in REST APIs, so we did not build them. We call them.

I will run `python api/prefect_api_client.py`. It asks the API for our deployment, the flow, recent flow runs, the number of runs by state, the task runs, the logs, the work pools and the artifacts. Each line shows the HTTP status code in brackets. 200 means success. There is also one deliberate wrong request that returns 404, so we can see an error handled properly.

The script saves the raw responses and builds this HTML page, which shows the details in one place."

### D2. Postman (10:30 – 11:45)
**Show:** Postman with the collection open.

**Say:**
"Now Postman. The environment holds the base URL and the API key. The key is hidden here, because it is a
secret.

Request 1 gets our deployment by name. You can see the 200 status, the response body and the Test Results tab, which checks the status code and response time. Request 3 lists the recent flow runs, and request 5 lists the task runs of one run.

We also tested failure cases on purpose. Request 10 asks for an unknown deployment and returns 404. Request 11
sends an invalid body and returns 422. Request 12 sends no API key and returns 401.

To finish, I will run the whole collection with the Collection Runner. All tests pass."

**Show:** Collection Runner, then Run.

### D3. Wrap-up (11:45 – 12:15)
**Say:**
"To sum up: the main findings are that deposit policy, lead time and guest engagement drive cancellations.
Guests who make special requests cancel less. The pipeline ingests, cleans and analyses the data
automatically every 2 minutes on Prefect Cloud. It is monitored through logs and artifacts, and everything is reachable through REST APIs. Thank you."

**After recording:** stop `deploy.py` with Ctrl+C, or pause the schedule in the UI, so it doesn't keep running.
