"""Main Prefect flow: Hotel Booking Cancellation DataOps pipeline.

Run once locally:      python flows/hotel_pipeline.py
Deploy every 2 min:    python deploy.py
"""
import sys
import time
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent))

from prefect import flow

from tasks.eda import (binning, categorical_correlation, encode_features,
                       feature_importance, numeric_correlation)
from tasks.ingest import ingest_data, validate_data
from tasks.logging_utils import log
from tasks.preprocess import (check_missing_values, clean_and_impute, display_data_types,
                              normalize_data, summary_statistics)
from tasks.report import publish_run_report
from tasks.visualize import bivariate_plots, univariate_plots


@flow(name="hotel-booking-dataops-flow", log_prints=True)
def hotel_booking_pipeline():
    started = time.time()
    log("===== Hotel Booking DataOps pipeline started =====")

    # 1.2 Ingestion + quality gate
    raw = ingest_data()
    quality = validate_data(raw)

    # 1.3 Pre-processing
    summary_statistics(raw)
    display_data_types(raw)
    missing = check_missing_values(raw)
    clean = clean_and_impute(raw)
    normalize_data(clean)

    # 1.4 EDA
    numeric_correlation(clean)
    chi = categorical_correlation(clean)
    binned = binning(clean)
    encoded = encode_features(binned)
    importance = feature_importance(encoded)
    uni = univariate_plots(clean)
    bi = bivariate_plots(clean, importance)

    # Monitoring
    summary = publish_run_report(quality, missing, chi, importance, len(clean),
                                 len(uni) + len(bi), started, time.time())
    log("===== Pipeline finished in %.1f s =====" % summary["duration_sec"])
    return summary


if __name__ == "__main__":
    hotel_booking_pipeline()
