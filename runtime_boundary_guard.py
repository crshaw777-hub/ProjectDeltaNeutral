"""
Runtime checks for process-boundary invariants.

The main bot/UI process must not import the NADO SDK directly. NADO SDK usage
belongs in the venv_nado worker process and communicates with the main process
through Redis IPC.
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path
from typing import Iterable


PROJECT_ROOT = Path(__file__).resolve().parent

ALLOWED_NADO_IMPORT_FILES = {
    PROJECT_ROOT / "nado_worker.py",
}

SKIP_DIR_NAMES = {
    ".git",
    ".pytest_cache",
    "__pycache__",
    "venv",
    "venv_lighter",
    "venv_nado",
    "old",
    "scratch",
}


def _iter_project_python_files() -> Iterable[Path]:
    for path in PROJECT_ROOT.rglob("*.py"):
        if any(part in SKIP_DIR_NAMES for part in path.relative_to(PROJECT_ROOT).parts[:-1]):
            continue
        yield path


def _imports_nado_protocol(path: Path) -> bool:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except SyntaxError:
        return False

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "nado_protocol" or alias.name.startswith("nado_protocol."):
                    return True
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if module == "nado_protocol" or module.startswith("nado_protocol."):
                return True
    return False


def assert_nado_boundary() -> None:
    offenders = []
    for path in _iter_project_python_files():
        resolved = path.resolve()
        if resolved in ALLOWED_NADO_IMPORT_FILES:
            continue
        if _imports_nado_protocol(resolved):
            offenders.append(resolved.relative_to(PROJECT_ROOT))

    loaded = [
        name
        for name in sys.modules
        if name == "nado_protocol" or name.startswith("nado_protocol.")
    ]

    if offenders or loaded:
        details = []
        if offenders:
            details.append(
                "Forbidden direct nado_protocol imports in main runtime files: "
                + ", ".join(str(path) for path in offenders)
            )
        if loaded:
            details.append(
                "nado_protocol is already loaded in this process: "
                + ", ".join(sorted(loaded)[:10])
            )
        raise RuntimeError(
            "NADO virtualenv boundary violation detected. "
            "NADO SDK must run only in venv_nado/nado_worker.py via Redis IPC. "
            + " | ".join(details)
        )
