"""Monitoring: publish run results as Prefect artifacts (shown on the Prefect Cloud
dashboard under Artifacts / the flow run page) and keep a local run history."""
import json
from datetime import datetime, timezone

import pandas as pd
from prefect import task
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from prefect.runtime import flow_run

from tasks.config import REPORTS_DIR
from tasks.logging_utils import log


@task(name="publish_run_report")
def publish_run_report(quality: dict, missing: pd.DataFrame, chi: pd.DataFrame,
                       importance: pd.DataFrame, clean_rows: int, n_plots: int,
                       started: float, finished: float) -> dict:
    duration = round(finished - started, 1)
    run_name = flow_run.get_name() or "local"
    summary = {
        "run_name": run_name,
        "finished_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "duration_sec": duration,
        "raw_rows": quality["row_count"],
        "clean_rows": clean_rows,
        "duplicates": quality["duplicate_rows"],
        "plots_generated": n_plots,
        "top_feature": importance.iloc[0]["feature"],
    }

    md = f"""# Hotel Booking DataOps run: `{run_name}`

| Metric | Value |
|---|---|
| Raw rows | {summary['raw_rows']:,} |
| Clean rows | {summary['clean_rows']:,} |
| Duplicate rows (kept) | {summary['duplicates']:,} |
| Plots generated | {n_plots} |
| Pipeline duration | {duration} s |
| Top predictor of cancellation | `{summary['top_feature']}` |

## Missing values before imputation
{missing.to_markdown(index=False)}

## Strongest categorical associations (Cramer's V)
{chi[['feature', 'cramers_v']].head(5).to_markdown(index=False)}
"""
    create_markdown_artifact(key="hotel-dataops-run-summary", markdown=md,
                             description="Summary of the latest pipeline run")
    create_table_artifact(key="hotel-feature-importance",
                          table=importance.head(15).round(4).to_dict(orient="records"),
                          description="Top 15 features (Decision Tree & Random Forest)")

    hist = REPORTS_DIR / "run_history.csv"
    pd.DataFrame([summary]).to_csv(hist, mode="a", header=not hist.exists(), index=False)
    (REPORTS_DIR / "latest_run.json").write_text(json.dumps(summary, indent=2))
    log(f"Run summary: {summary}")
    return summary
