"""1.2 Data Ingestion."""
import urllib.request

import pandas as pd
from prefect import task

from tasks.config import DATA_URL, RAW_DATA
from tasks.logging_utils import log


@task(name="ingest_data", retries=2, retry_delay_seconds=10)
def ingest_data() -> pd.DataFrame:
    if not RAW_DATA.exists():
        log(f"Raw file not found, downloading from {DATA_URL}")
        RAW_DATA.parent.mkdir(parents=True, exist_ok=True)
        urllib.request.urlretrieve(DATA_URL, RAW_DATA)

    # Kaggle file uses the literal string "NULL" for missing agent/company
    df = pd.read_csv(RAW_DATA, na_values=["NULL", "NA", ""])
    log(f"Ingested {len(df):,} rows x {df.shape[1]} columns from {RAW_DATA.name}")
    return df


@task(name="validate_data")
def validate_data(df: pd.DataFrame) -> dict:
    """Data-quality gate (schema, completeness, validity, uniqueness checks)."""
    required = {"hotel", "is_canceled", "lead_time", "adr", "adults",
                "children", "babies", "arrival_date_month", "deposit_type"}
    missing_cols = required - set(df.columns)
    if missing_cols:
        raise ValueError(f"Schema check failed, missing columns: {missing_cols}")

    checks = {
        "row_count": int(len(df)),
        "row_count_ok": bool(len(df) > 10_000),
        "target_values_ok": bool(set(df["is_canceled"].unique()) <= {0, 1}),
        "negative_adr_rows": int((df["adr"] < 0).sum()),
        "zero_guest_rows": int(((df["adults"] + df["children"].fillna(0) + df["babies"]) == 0).sum()),
        "duplicate_rows": int(df.duplicated().sum()),
    }
    if not (checks["row_count_ok"] and checks["target_values_ok"]):
        raise ValueError(f"Data quality gate failed: {checks}")
    log(f"Data quality checks: {checks}")
    return checks
