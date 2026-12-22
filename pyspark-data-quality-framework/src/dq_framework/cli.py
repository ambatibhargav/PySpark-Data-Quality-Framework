"""Command-line entry point: run checks against a CSV file.

    python -m dq_framework.cli \
        --config config/checks.example.yaml \
        --data data/sample_orders.csv \
        --reference customers=data/sample_customers.csv:customer_id \
        --output output/dq_report.json

Exit codes are the contract with orchestrators (Airflow / Databricks Jobs):
0 = gate passed (warnings allowed), 1 = gate failed, 2 = bad usage/config.
That is what lets a DAG stop a bad load from publishing downstream.
"""

from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path
from typing import Any

from .config_loader import load_config
from .engine import ConfigError, run_checks
from .reporting import format_console, write_json_report


def _coerce(value: str) -> Any:
    """CSV is all strings; recover ints/floats so numeric checks behave.

    Deliberately conservative: anything ambiguous stays a string and the
    schema check will flag it if the config expected a number.
    """
    if value == "":
        return None
    try:
        return int(value)
    except ValueError:
        pass
    try:
        return float(value)
    except ValueError:
        return value


def read_csv_rows(path: str | Path) -> list[dict[str, Any]]:
    with open(path, newline="", encoding="utf-8") as handle:
        return [
            {key: _coerce(value) for key, value in row.items()}
            for row in csv.DictReader(handle)
        ]


def _parse_reference(spec: str) -> tuple[str, list[Any]]:
    """Parse ``name=path.csv:column`` into (name, [values])."""
    try:
        name, rest = spec.split("=", 1)
        path, column = rest.rsplit(":", 1)
    except ValueError as exc:
        raise ConfigError(
            f"Invalid --reference {spec!r}; expected name=path.csv:column"
        ) from exc
    rows = read_csv_rows(path)
    if rows and column not in rows[0]:
        raise ConfigError(f"Column {column!r} not in {path}. Columns: {list(rows[0])}")
    return name, [row[column] for row in rows]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run data-quality checks on a CSV file.")
    parser.add_argument("--config", required=True, help="YAML/JSON check config")
    parser.add_argument("--data", required=True, help="CSV file to check")
    parser.add_argument(
        "--reference", action="append", default=[],
        help="Reference data as name=path.csv:column (repeatable)",
    )
    parser.add_argument("--output", help="Optional path to write the JSON report")
    args = parser.parse_args(argv)

    try:
        config = load_config(args.config)
        rows = read_csv_rows(args.data)
        reference_data = dict(_parse_reference(spec) for spec in args.reference)
        report = run_checks(rows, config, reference_data=reference_data)
    except (ConfigError, FileNotFoundError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    print(format_console(report))
    if args.output:
        write_json_report(report, args.output)
        print(f"\nJSON report written to {args.output}")
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
