"""The engine: turn a config dict into executed checks and a gate decision.

Config shape (see ``config/checks.example.yaml``)::

    dataset: orders
    checks:
      - id: orders_pk_not_null
        type: not_null
        severity: error          # error | warn | info (default: error)
        params:
          columns: [order_id]
          max_null_pct: 0

Adding a check type = write a function in ``checks.py`` and register it in
``CHECK_REGISTRY`` below. Nothing else changes: config, reporting, the audit
table and the gate all work off the common ``CheckResult`` shape.
"""

from __future__ import annotations

from typing import Any, Callable, Mapping, Sequence

from . import checks as _checks
from .models import CheckResult, DQReport, Severity, new_run_id

# Registry maps the config ``type:`` string to the implementing function.
CHECK_REGISTRY: dict[str, Callable[..., CheckResult]] = {
    "not_null": _checks.check_not_null,
    "no_duplicates": _checks.check_no_duplicates,
    "schema": _checks.check_schema,
    "referential_integrity": _checks.check_referential_integrity,
    "freshness": _checks.check_freshness,
    "reconciliation": _checks.check_reconciliation,
    "value_range": _checks.check_value_range,
    "allowed_values": _checks.check_allowed_values,
    "row_count": _checks.check_row_count,
}


class ConfigError(ValueError):
    """Raised for malformed check configuration (a developer error, not bad data)."""


def validate_config(config: Mapping[str, Any]) -> None:
    """Validate structure early, before any data is touched.

    Failing fast on a typo'd check type beats discovering it after a
    40-minute Spark job has already run.
    """
    if not isinstance(config, Mapping):
        raise ConfigError("Config must be a mapping with 'dataset' and 'checks'.")
    if not config.get("dataset"):
        raise ConfigError("Config is missing required key 'dataset'.")
    check_list = config.get("checks")
    if not isinstance(check_list, list) or not check_list:
        raise ConfigError("Config 'checks' must be a non-empty list.")

    seen_ids: set[str] = set()
    for entry in check_list:
        if not isinstance(entry, Mapping):
            raise ConfigError(f"Each check must be a mapping, got: {entry!r}")
        check_id = entry.get("id")
        if not check_id:
            raise ConfigError(f"Check is missing required key 'id': {entry!r}")
        if check_id in seen_ids:
            raise ConfigError(f"Duplicate check id {check_id!r} in config.")
        seen_ids.add(check_id)

        check_type = entry.get("type")
        if check_type not in CHECK_REGISTRY:
            raise ConfigError(
                f"Check {check_id!r} has unknown type {check_type!r}. "
                f"Known types: {sorted(CHECK_REGISTRY)}"
            )
        Severity.parse(entry.get("severity", "error"))  # raises on bad value
        params = entry.get("params", {})
        if not isinstance(params, Mapping):
            raise ConfigError(f"Check {check_id!r}: 'params' must be a mapping.")


def run_checks(
    rows: Sequence[Mapping[str, Any]],
    config: Mapping[str, Any],
    *,
    reference_data: Mapping[str, Sequence[Any]] | None = None,
    run_id: str | None = None,
) -> DQReport:
    """Run every configured check against ``rows`` and return a report.

    ``reference_data`` supplies lookup values for referential-integrity
    checks: a check with ``params: {column: customer_id, reference: customers}``
    resolves ``reference`` against ``reference_data["customers"]`` (the list
    of valid customer ids). Keeping the values out of the YAML means the
    config stays stable while the reference data changes daily.
    """
    validate_config(config)
    dataset = str(config["dataset"])
    run_id = run_id or new_run_id()
    reference_data = reference_data or {}

    results: list[CheckResult] = []
    for entry in config["checks"]:
        params = dict(entry.get("params", {}))

        # Resolve a named reference dataset into concrete values.
        if entry["type"] == "referential_integrity" and "reference" in params:
            ref_name = params.pop("reference")
            if ref_name not in reference_data:
                raise ConfigError(
                    f"Check {entry['id']!r} references {ref_name!r}, but no such "
                    f"reference data was supplied. Available: {sorted(reference_data)}"
                )
            params["reference_values"] = reference_data[ref_name]

        func = CHECK_REGISTRY[entry["type"]]
        try:
            result = func(
                rows,
                check_id=str(entry["id"]),
                dataset=dataset,
                severity=Severity.parse(entry.get("severity", "error")),
                **params,
            )
        except TypeError as exc:
            # Almost always a misspelled param name in YAML; say so plainly.
            raise ConfigError(
                f"Check {entry['id']!r} ({entry['type']}) got invalid params "
                f"{sorted(params)}: {exc}"
            ) from exc
        result.run_id = run_id
        results.append(result)

    return DQReport(dataset=dataset, run_id=run_id, results=results)
