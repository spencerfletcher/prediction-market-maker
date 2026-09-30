"""Layer pin: nothing under `bot/` imports `scripts.*`, at module level or inside a function."""
from __future__ import annotations

import ast
from pathlib import Path

BOT = Path(__file__).resolve().parents[1] / "bot"

#: (file relative to the repo, imported module).
ALLOWED: frozenset[tuple[str, str]] = frozenset()


def _scripts_imports(path: Path) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
        if isinstance(node, ast.Import):
            found.update(a.name for a in node.names
                         if a.name == "scripts" or a.name.startswith("scripts."))
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            if node.module == "scripts":
                found.update(f"scripts.{a.name}" for a in node.names)
            elif node.module.startswith("scripts."):
                found.add(node.module)
    return found


def _violations() -> set[tuple[str, str]]:
    root = BOT.parent
    return {(str(p.relative_to(root)), mod)
            for p in sorted(BOT.rglob("*.py")) for mod in _scripts_imports(p)}


def test_no_bot_module_imports_scripts() -> None:
    found = _violations()
    assert found - ALLOWED == set(), sorted(found - ALLOWED)
    # A stale allowance must be deleted, so the list only shrinks.
    assert ALLOWED - found == set(), sorted(ALLOWED - found)
