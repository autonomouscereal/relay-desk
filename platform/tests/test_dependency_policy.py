from __future__ import annotations

import ast
import unittest
from pathlib import Path


PLATFORM_ROOT = Path(__file__).resolve().parents[1]
FORBIDDEN = {
    "chroma",
    "chromadb",
    "django",
    "ormar",
    "peewee",
    "piccolo",
    "pony",
    "pydantic",
    "sqlalchemy",
    "sqlmodel",
    "sqlite3",
    "tortoise",
    "tortoise_orm",
}


class DependencyPolicyTests(unittest.TestCase):
    def test_python_sources_do_not_import_forbidden_database_layers(self) -> None:
        violations: list[str] = []
        for path in PLATFORM_ROOT.rglob("*.py"):
            if "runtime" in path.parts or "node_modules" in path.parts:
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                names: list[str] = []
                if isinstance(node, ast.Import):
                    names = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom) and node.module:
                    names = [node.module]
                for name in names:
                    root = name.split(".", 1)[0].casefold()
                    if root in FORBIDDEN:
                        violations.append(f"{path}: {name}")
        self.assertEqual(violations, [])

    def test_requirement_files_do_not_include_forbidden_packages(self) -> None:
        violations: list[str] = []
        for path in PLATFORM_ROOT.rglob("requirements*.txt"):
            if "runtime" in path.parts:
                continue
            for line in path.read_text(encoding="utf-8").splitlines():
                package = line.split(";", 1)[0].strip().split("[", 1)[0]
                package = package.split("=", 1)[0].split("<", 1)[0].split(">", 1)[0]
                if package.casefold().replace("-", "_") in FORBIDDEN:
                    violations.append(f"{path}: {line}")
        self.assertEqual(violations, [])


if __name__ == "__main__":
    unittest.main()
