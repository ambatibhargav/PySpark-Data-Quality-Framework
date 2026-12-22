"""Load check configuration from YAML (or JSON).

PyYAML is the only runtime dependency of the core framework, and even that
is optional: JSON configs load with the standard library alone. That keeps
the framework usable in locked-down environments where installing packages
needs approval.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .engine import ConfigError, validate_config


def load_config(path: str | Path) -> dict[str, Any]:
    """Load and validate a YAML/JSON check config from disk."""
    path = Path(path)
    if not path.exists():
        raise ConfigError(f"Config file not found: {path}")

    text = path.read_text(encoding="utf-8")
    suffix = path.suffix.lower()
    if suffix == ".json":
        config = json.loads(text)
    elif suffix in (".yaml", ".yml"):
        config = _load_yaml(text, path)
    else:
        raise ConfigError(f"Unsupported config format {suffix!r}; use .yaml or .json")

    if not isinstance(config, dict):
        raise ConfigError(f"Config in {path} must be a mapping at the top level.")
    validate_config(config)
    return config


def _load_yaml(text: str, path: Path) -> Any:
    try:
        import yaml  # PyYAML; imported lazily so JSON-only use needs no deps.
    except ImportError as exc:
        raise ConfigError(
            "PyYAML is required for YAML configs. Install it with "
            "`pip install pyyaml`, or convert the config to JSON."
        ) from exc
    try:
        # safe_load only: config files must never construct arbitrary objects.
        return yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ConfigError(f"Invalid YAML in {path}: {exc}") from exc
