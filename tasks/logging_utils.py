"""Logging helper: every message goes to the Prefect run logger (visible in the
Prefect Cloud dashboard) AND to logs/pipeline.log on disk."""
import logging

from prefect import get_run_logger

from tasks.config import LOG_DIR

_file_logger = logging.getLogger("hotel_dataops_file")
if not _file_logger.handlers:
    _file_logger.setLevel(logging.INFO)
    fh = logging.FileHandler(LOG_DIR / "pipeline.log", encoding="utf-8")
    fh.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
    _file_logger.addHandler(fh)
    _file_logger.propagate = False


def log(msg: str, level: str = "info") -> None:
    try:
        getattr(get_run_logger(), level)(msg)
    except Exception:  # called outside a flow/task run
        print(msg)
    getattr(_file_logger, level)(msg)
