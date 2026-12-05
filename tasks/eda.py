"""1.4 Exploratory Data Analysis: correlation (numeric & categorical), binning,
encoding, and feature importance."""
import numpy as np
import pandas as pd
from prefect import task
from scipy import stats
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier

from tasks.config import (LEAKAGE_COLS, NOMINAL_COLS, PROCESSED_DIR, RANDOM_STATE,
                          REPORTS_DIR, TARGET)
from tasks.logging_utils import log

NUMERIC_FOR_CORR = [
    TARGET, "lead_time", "total_nights", "adults", "children", "babies",
    "is_repeated_guest", "previous_cancellations", "previous_bookings_not_canceled",
    "booking_changes", "days_in_waiting_list", "adr", "required_car_parking_spaces",
    "total_of_special_requests", "room_changed", "has_agent", "has_company",
]


@task(name="numeric_correlation")
def numeric_correlation(df: pd.DataFrame) -> pd.DataFrame:
    corr = df[NUMERIC_FOR_CORR].corr(method="pearson")
    corr.round(3).to_csv(REPORTS_DIR / "pearson_correlation_matrix.csv")

    rows = []
    for col in NUMERIC_FOR_CORR[1:]:
        r, p = stats.pearsonr(df[col], df[TARGET])
        rows.append({"feature": col, "pearson_r": round(r, 4), "p_value": p})
    target_corr = pd.DataFrame(rows).sort_values("pearson_r", key=np.abs, ascending=False)
    target_corr.to_csv(REPORTS_DIR / "correlation_with_target.csv", index=False)

    r, p = stats.pearsonr(df["lead_time"], df["adr"])
    log(f"Pearson(lead_time, adr) = {r:.4f} (p={p:.2e})")
    log("Top correlations with is_canceled:\n" + target_corr.head(6).to_string(index=False))
    return target_corr


def _cramers_v(table: pd.DataFrame, chi2: float) -> float:
    n = table.to_numpy().sum()
    k = min(table.shape) - 1
    return float(np.sqrt(chi2 / (n * k))) if k > 0 else 0.0


@task(name="categorical_correlation")
def categorical_correlation(df: pd.DataFrame) -> pd.DataFrame:
    """Chi-square test of independence + Cramer's V for each categorical feature vs target."""
    rows = []
    for col in NOMINAL_COLS + ["arrival_date_month"]:
        table = pd.crosstab(df[col], df[TARGET])
        chi2, p, dof, _ = stats.chi2_contingency(table)
        rows.append({"feature": col, "chi2": round(chi2, 1), "dof": dof, "p_value": p,
                     "cramers_v": round(_cramers_v(table, chi2), 4),
                     "dependent_at_5pct": p < 0.05})
    res = pd.DataFrame(rows).sort_values("cramers_v", ascending=False)
    res.to_csv(REPORTS_DIR / "chi_square_results.csv", index=False)
    log("Chi-square / Cramer's V vs is_canceled:\n"
        + res[["feature", "chi2", "p_value", "cramers_v"]].to_string(index=False))
    return res


@task(name="binning")
def binning(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    # Equal-width (distance) binning
    df["lead_time_width_bin"] = pd.cut(df["lead_time"], bins=5)
    # Equal-frequency (quantile) binning
    df["lead_time_freq_bin"] = pd.qcut(df["lead_time"], q=5, duplicates="drop")
    # Domain-driven binning on price
    df["adr_band"] = pd.cut(df["adr"], bins=[-0.01, 50, 100, 150, 200, 1000],
                            labels=["<50", "50-100", "100-150", "150-200", "200+"])

    out = []
    for col in ["lead_time_width_bin", "lead_time_freq_bin", "adr_band"]:
        g = (df.groupby(col, observed=True)[TARGET]
               .agg(bookings="count", cancel_rate="mean").reset_index())
        g["cancel_rate"] = g["cancel_rate"].round(3)
        g.insert(0, "binning", col)
        g = g.rename(columns={col: "bin"})
        g["bin"] = g["bin"].astype(str)
        out.append(g)
    summary = pd.concat(out, ignore_index=True)
    summary.to_csv(REPORTS_DIR / "binning_summary.csv", index=False)
    log("Binning summary (bookings and cancel rate per bin):\n" + summary.to_string(index=False))
    return df


@task(name="encode_features")
def encode_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.drop(columns=LEAKAGE_COLS + ["assigned_room_type", "arrival_date_month",
                                         "lead_time_width_bin", "lead_time_freq_bin"],
                 errors="ignore").copy()
    # Ordinal / label encoding for the price band
    df["adr_band"] = df["adr_band"].cat.codes
    # Frequency encoding for high-cardinality country (~178 values)
    df["country_freq"] = df["country"].map(df["country"].value_counts(normalize=True))
    df = df.drop(columns=["country"])
    # Binary encoding for the two-valued hotel column, one-hot for other nominal columns
    df["is_city_hotel"] = (df["hotel"] == "City Hotel").astype(int)
    df = df.drop(columns=["hotel"])
    onehot = [c for c in NOMINAL_COLS if c != "hotel"]
    df = pd.get_dummies(df, columns=onehot, drop_first=False, dtype=int)
    df.to_csv(PROCESSED_DIR / "hotel_bookings_encoded.csv", index=False)
    log(f"Encoded dataset: {df.shape[0]:,} rows x {df.shape[1]} columns "
        f"(one-hot: {onehot}; binary: hotel; frequency: country; ordinal: adr_band)")
    return df


@task(name="feature_importance")
def feature_importance(encoded: pd.DataFrame, sample_size: int = 40_000) -> pd.DataFrame:
    data = encoded.sample(n=min(sample_size, len(encoded)), random_state=RANDOM_STATE)
    X = data.drop(columns=[TARGET])
    y = data[TARGET]
    X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.25, stratify=y,
                                              random_state=RANDOM_STATE)

    models = {
        "decision_tree": DecisionTreeClassifier(max_depth=10, random_state=RANDOM_STATE),
        "random_forest": RandomForestClassifier(n_estimators=100, max_depth=14, n_jobs=-1,
                                                random_state=RANDOM_STATE),
    }
    imp = pd.DataFrame({"feature": X.columns})
    for name, model in models.items():
        model.fit(X_tr, y_tr)
        pred = model.predict(X_te)
        log(f"{name}: accuracy={accuracy_score(y_te, pred):.4f}, f1={f1_score(y_te, pred):.4f}")
        imp[name] = model.feature_importances_
    imp = imp.sort_values("random_forest", ascending=False).reset_index(drop=True)
    imp.round(4).to_csv(REPORTS_DIR / "feature_importance.csv", index=False)
    log("Top 10 features (Random Forest):\n" + imp.head(10).round(4).to_string(index=False))
    return imp
