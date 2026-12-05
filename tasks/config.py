"""Shared paths and settings for the Hotel Booking DataOps pipeline."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

RAW_DATA = PROJECT_ROOT / "data" / "raw" / "hotel_bookings.csv"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
PLOTS_DIR = PROJECT_ROOT / "outputs" / "plots"
REPORTS_DIR = PROJECT_ROOT / "outputs" / "reports"
LOG_DIR = PROJECT_ROOT / "logs"

# Public mirror of the Kaggle "Hotel Booking Demand" dataset
# (https://www.kaggle.com/datasets/jessemostipak/hotel-booking-demand).
# Used only if data/raw/hotel_bookings.csv is missing.
DATA_URL = (
    "https://raw.githubusercontent.com/rfordatascience/tidytuesday/master/"
    "data/2020/2020-02-11/hotels.csv"
)

TARGET = "is_canceled"

# Columns that are only known AFTER the booking outcome -> target leakage.
LEAKAGE_COLS = ["reservation_status", "reservation_status_date"]

NOMINAL_COLS = [
    "hotel", "meal", "market_segment", "distribution_channel",
    "reserved_room_type", "deposit_type", "customer_type",
]

MONTH_ORDER = [
    "January", "February", "March", "April", "May", "June", "July",
    "August", "September", "October", "November", "December",
]

RANDOM_STATE = 42

for d in (PROCESSED_DIR, PLOTS_DIR, REPORTS_DIR, LOG_DIR):
    d.mkdir(parents=True, exist_ok=True)
