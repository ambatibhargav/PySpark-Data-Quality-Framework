"""Reusable, config-driven data-quality framework.

Quick start::

    from dq_framework import load_config, run_checks, format_console

    config = load_config("config/checks.example.yaml")
    report = run_checks(rows, config, reference_data={"customers": customer_ids})
    print(format_console(report))
    assert report.passed, "Data-quality gate failed"

The core engine is pure Python (testable without Spark); PySpark execution
lives in :mod:`dq_framework.spark_adapter` and is imported only on demand.
"""

from .config_loader import load_config
from .engine import CHECK_REGISTRY, ConfigError, run_checks, validate_config
from .models import CheckResult, DQReport, Severity
from .reporting import format_console, to_audit_rows, write_json_report

__all__ = [
    "CHECK_REGISTRY",
    "CheckResult",
    "ConfigError",
    "DQReport",
    "Severity",
    "format_console",
    "load_config",
    "run_checks",
    "to_audit_rows",
    "validate_config",
    "write_json_report",
]

__version__ = "0.1.0"
