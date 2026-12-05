"""1.3 Data Pre-processing: summary statistics, data types, missing values,
imputation of numeric columns, cleaning, and normalization."""
import pandas as pd
from prefect import task
from sklearn.preprocessing import MinMaxScaler

from tasks.config import LEAKAGE_COLS, MONTH_ORDER, PROCESSED_DIR, REPORTS_DIR, TARGET
from tasks.logging_utils import log


@task(name="summary_statistics")
def summary_statistics(df: pd.DataFrame) -> dict:
    numeric = df.select_dtypes(include="number").describe().T.round(2)
    categorical = df.select_dtypes(exclude="number").describe().T
    numeric.to_csv(REPORTS_DIR / "summary_numeric.csv")
    categorical.to_csv(REPORTS_DIR / "summary_categorical.csv")
    log(f"Summary statistics computed for {len(numeric)} numeric and "
        f"{len(categorical)} categorical columns")
    log("Numeric summary (head):\n" + numeric[["mean", "std", "min", "max"]].head(8).to_string())
    return {"numeric_cols": len(numeric), "categorical_cols": len(categorical)}


@task(name="display_data_types")
def display_data_types(df: pd.DataFrame) -> pd.DataFrame:
    dtypes = pd.DataFrame({"column": df.columns, "dtype": df.dtypes.astype(str).values})
    dtypes.to_csv(REPORTS_DIR / "data_types.csv", index=False)
    log("Data types: " + ", ".join(f"{t}={n}" for t, n in dtypes["dtype"].value_counts().items()))
    return dtypes


@task(name="check_missing_values")
def check_missing_values(df: pd.DataFrame) -> pd.DataFrame:
    miss = df.isna().sum()
    report = pd.DataFrame({
        "column": miss.index,
        "missing_count": miss.values,
        "missing_pct": (miss.values / len(df) * 100).round(2),
    })
    report = report[report["missing_count"] > 0].sort_values("missing_count", ascending=False)
    report.to_csv(REPORTS_DIR / "missing_values.csv", index=False)
    log("Missing values:\n" + report.to_string(index=False))
    return report


@task(name="clean_and_impute")
def clean_and_impute(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    before = len(df)

    # --- numeric imputation ---
    children_median = df["children"].median()
    df["children"] = df["children"].fillna(children_median)
    # agent is a numeric ID; missing means "booked without an agent"
    df["has_agent"] = df["agent"].notna().astype(int)
    df["agent"] = df["agent"].fillna(0)
    # company is ~94% missing: keep only a flag and drop the ID column
    df["has_company"] = df["company"].notna().astype(int)
    df = df.drop(columns=["company"])
    # categorical imputation
    df["country"] = df["country"].fillna(df["country"].mode()[0])

    # --- invalid rows ---
    df = df[(df["adults"] + df["children"] + df["babies"]) > 0]
    df = df[(df["adr"] >= 0) & (df["adr"] < 1000)]

    # --- feature engineering ---
    df["total_nights"] = df["stays_in_weekend_nights"] + df["stays_in_week_nights"]
    df["total_guests"] = df["adults"] + df["children"] + df["babies"]
    df["arrival_month_num"] = df["arrival_date_month"].map(
        {m: i + 1 for i, m in enumerate(MONTH_ORDER)})
    df["room_changed"] = (df["reserved_room_type"] != df["assigned_room_type"]).astype(int)

    df.to_csv(PROCESSED_DIR / "hotel_bookings_clean.csv", index=False)
    log(f"Imputed children with median={children_median}, agent with 0 (+has_agent flag), "
        f"country with mode; dropped company (+has_company flag). "
        f"Removed {before - len(df)} invalid rows -> {len(df):,} rows. "
        f"Remaining nulls: {int(df.isna().sum().sum())}")
    return df


@task(name="normalize_data")
def normalize_data(df: pd.DataFrame) -> pd.DataFrame:
    exclude = {TARGET, "is_repeated_guest", "has_agent", "has_company", "room_changed",
               "agent", "arrival_date_year"}
    num_cols = [c for c in df.select_dtypes(include="number").columns if c not in exclude]
    scaled = df.drop(columns=LEAKAGE_COLS, errors="ignore").copy()
    scaled[num_cols] = MinMaxScaler().fit_transform(scaled[num_cols])
    scaled.to_csv(PROCESSED_DIR / "hotel_bookings_normalized.csv", index=False)
    preview = scaled[num_cols].describe().T[["min", "max", "mean"]].round(3)
    preview.to_csv(REPORTS_DIR / "normalization_summary.csv")
    log(f"Min-Max normalized {len(num_cols)} numeric columns to [0, 1]")
    return scaled
