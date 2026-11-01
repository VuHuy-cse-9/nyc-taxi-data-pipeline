"""Expand ${ENV_VAR} placeholders in a JSON connector template safely."""

import json
import os
import re
import sys
from pathlib import Path
from typing import Any

PLACEHOLDER = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def expand(value: Any) -> Any:
    if isinstance(value, str):
        def replace(match: re.Match[str]) -> str:
            name = match.group(1)
            if name not in os.environ:
                raise ValueError(f"Required environment variable {name} is not set")
            return os.environ[name]

        return PLACEHOLDER.sub(replace, value)
    if isinstance(value, list):
        return [expand(item) for item in value]
    if isinstance(value, dict):
        return {key: expand(item) for key, item in value.items()}
    return value


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("Usage: render_config.py <connector-template.json>")
    template = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    json.dump(expand(template), sys.stdout, separators=(",", ":"))
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
