"""1.5 DataOps: create a Prefect deployment that runs the pipeline every 2 minutes.

Usage (after `prefect cloud login`):
    python deploy.py

This registers the deployment "hotel-dataops-every-2-min" in your Prefect Cloud
workspace and keeps a local process serving it. Leave this terminal open; every
120 seconds Prefect Cloud schedules a new flow run, and you can watch the runs,
task states and logs on the dashboard. Press Ctrl+C to stop.
"""
from datetime import timedelta

from flows.hotel_pipeline import hotel_booking_pipeline

if __name__ == "__main__":
    hotel_booking_pipeline.serve(
        name="hotel-dataops-every-2-min",
        interval=timedelta(minutes=2),
        tags=["dataops", "hotel-bookings", "assignment-1"],
        description="Ingest -> validate -> preprocess -> EDA -> visualize -> report, every 2 minutes",
        version="1.0",
    )
