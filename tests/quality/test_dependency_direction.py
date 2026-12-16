"""Chặn phụ thuộc ngược tầng, kể cả import trì hoãn trong thân hàm."""

import ast

from tests.support.paths import REPO_ROOT


def test_lower_layers_do_not_import_application_services():
    violations = []
    for layer in ("core", "domain", "clients", "repositories"):
        for path in (REPO_ROOT / "app" / layer).rglob("*.py"):
            for node in ast.walk(ast.parse(path.read_text())):
                if isinstance(node, ast.ImportFrom):
                    modules = [f"{node.module}.{name.name}" for name in node.names]
                elif isinstance(node, ast.Import):
                    modules = [name.name for name in node.names]
                else:
                    continue
                for name in modules:
                    if name.startswith(("app.services.", "app.workers.", "app.api.")):
                        violations.append(f"{path.relative_to(REPO_ROOT)}:{node.lineno} -> {name}")
    assert not violations, "\n".join(violations)
