"""1.4 Visualization: univariate and bivariate charts saved to outputs/plots."""
import matplotlib

matplotlib.use("Agg")  # headless: no display needed on a worker / server
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns
from prefect import task

from tasks.config import MONTH_ORDER, PLOTS_DIR, TARGET
from tasks.eda import NUMERIC_FOR_CORR
from tasks.logging_utils import log

sns.set_theme(style="whitegrid", palette="deep")


def _save(fig, name: str) -> str:
    path = PLOTS_DIR / name
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return name


@task(name="univariate_plots")
def univariate_plots(df: pd.DataFrame) -> list[str]:
    saved = []

    fig, ax = plt.subplots(figsize=(6, 4))
    df[TARGET].map({0: "Not canceled", 1: "Canceled"}).value_counts().plot.bar(ax=ax, color=["#4C72B0", "#C44E52"])
    ax.set_title("Booking outcome"); ax.set_xlabel(""); ax.set_ylabel("Bookings")
    ax.tick_params(axis="x", rotation=0)
    saved.append(_save(fig, "01_uni_cancellation_count.png"))

    fig, ax = plt.subplots(figsize=(7, 4))
    sns.histplot(df["lead_time"], bins=50, ax=ax)
    ax.set_title("Lead time distribution (days between booking and arrival)")
    saved.append(_save(fig, "02_uni_lead_time_hist.png"))

    fig, ax = plt.subplots(figsize=(7, 4))
    sns.histplot(df["adr"], bins=60, ax=ax)
    ax.set_title("Average Daily Rate (ADR) distribution")
    saved.append(_save(fig, "03_uni_adr_hist.png"))

    fig, ax = plt.subplots(figsize=(9, 4))
    sns.countplot(x="arrival_date_month", data=df, order=MONTH_ORDER, ax=ax, color="#4C72B0")
    ax.set_title("Bookings by arrival month"); ax.tick_params(axis="x", rotation=45)
    saved.append(_save(fig, "04_uni_bookings_by_month.png"))

    fig, ax = plt.subplots(figsize=(7, 4))
    df["market_segment"].value_counts().plot.barh(ax=ax, color="#55A868")
    ax.set_title("Bookings by market segment"); ax.invert_yaxis()
    saved.append(_save(fig, "05_uni_market_segment.png"))

    fig, ax = plt.subplots(figsize=(7, 4))
    df["country"].value_counts().head(10).plot.bar(ax=ax, color="#8172B2")
    ax.set_title("Top 10 guest countries"); ax.tick_params(axis="x", rotation=0)
    saved.append(_save(fig, "06_uni_top_countries.png"))

    log(f"Saved {len(saved)} univariate plots")
    return saved


@task(name="bivariate_plots")
def bivariate_plots(df: pd.DataFrame, importance: pd.DataFrame) -> list[str]:
    saved = []

    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    for ax, col in zip(axes, ["hotel", "deposit_type"]):
        rate = df.groupby(col)[TARGET].mean().sort_values(ascending=False)
        rate.plot.bar(ax=ax, color="#C44E52")
        ax.set_title(f"Cancellation rate by {col}"); ax.set_ylabel("Cancel rate")
        ax.tick_params(axis="x", rotation=0)
    saved.append(_save(fig, "07_bi_cancel_rate_hotel_deposit.png"))

    fig, ax = plt.subplots(figsize=(7, 4))
    sns.boxplot(x=TARGET, y="lead_time", data=df, ax=ax, showfliers=False)
    ax.set_xticks([0, 1], ["Not canceled", "Canceled"])
    ax.set_title("Lead time vs cancellation"); ax.set_xlabel("")
    saved.append(_save(fig, "08_bi_lead_time_vs_cancel.png"))

    fig, ax = plt.subplots(figsize=(9, 4))
    monthly = df.groupby(["arrival_month_num", "hotel"])["adr"].mean().reset_index()
    sns.lineplot(x="arrival_month_num", y="adr", hue="hotel", data=monthly, ax=ax,
                 marker="o", hue_order=["City Hotel", "Resort Hotel"])
    ax.set_xticks(range(1, 13), MONTH_ORDER, rotation=45)
    ax.set_xlabel("Arrival month"); ax.set_ylabel("Mean ADR")
    ax.set_title("Average daily rate by month and hotel")
    saved.append(_save(fig, "09_bi_adr_by_month_hotel.png"))

    fig, ax = plt.subplots(figsize=(8, 4))
    rate = df.groupby("market_segment")[TARGET].mean().sort_values()
    rate.plot.barh(ax=ax, color="#DD8452")
    ax.set_title("Cancellation rate by market segment"); ax.set_xlabel("Cancel rate")
    saved.append(_save(fig, "10_bi_cancel_by_segment.png"))

    fig, ax = plt.subplots(figsize=(11, 9))
    sns.heatmap(df[NUMERIC_FOR_CORR].corr(), cmap="RdBu_r", center=0, annot=True,
                fmt=".2f", annot_kws={"size": 7}, ax=ax)
    ax.set_title("Pearson correlation heatmap")
    saved.append(_save(fig, "11_bi_correlation_heatmap.png"))

    fig, ax = plt.subplots(figsize=(8, 5))
    top = importance.head(15).iloc[::-1]
    ax.barh(top["feature"], top["random_forest"], color="#4C72B0")
    ax.set_title("Top 15 features by Random Forest importance")
    saved.append(_save(fig, "12_feature_importance.png"))

    fig, ax = plt.subplots(figsize=(7, 4))
    sns.barplot(x="total_of_special_requests", y=TARGET, data=df, ax=ax,
                errorbar=None, color="#64B5CD")
    ax.set_title("Cancellation rate by number of special requests"); ax.set_ylabel("Cancel rate")
    saved.append(_save(fig, "13_bi_special_requests_vs_cancel.png"))

    log(f"Saved {len(saved)} bivariate plots to {PLOTS_DIR}")
    return saved
