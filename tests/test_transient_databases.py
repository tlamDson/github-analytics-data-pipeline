"""Every CREATE DATABASE the repo runs creates a TRANSIENT MotherDuck database (ticket T-0113).

A standard MotherDuck database keeps replaced data in failsafe for 7 days, a TRANSIENT one for
1 day, and the choice is only made at creation (docs/motherduck-storage.md). Scans the string
literals of the Python code (docstrings excluded), the ``.sql`` files and the ``run:`` steps of the
workflows.
"""

from __future__ import annotations

import ast
import re
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
CODE_DIRS = ("repopulse", "benchmarks", "scripts", "dags", "eventspec", "simkit", "transform")
SKIP_PARTS = {"__pycache__", "target", "dbt_packages", "logs"}
CREATE = re.compile(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?DATABASE\b", re.I)
# Sites known to create a MotherDuck database; the scan must see them, or it checks nothing.
KNOWN_SITES = {
    "repopulse/golddb.py",
    "repopulse/pathcompare.py",
    "repopulse/pipeline.py",
    "benchmarks/engine_matrix.py",
}


def is_transient_create(statement: str) -> bool:
    """A CREATE DATABASE statement that asks for TRANSIENT and never replaces an existing one."""
    return "(TRANSIENT)" in statement.upper() and not re.search(
        r"\bOR\s+REPLACE\b", statement, re.I
    )


def _files(pattern: str) -> Iterator[Path]:
    for name in CODE_DIRS:
        for path in sorted((ROOT / name).rglob(pattern)):
            if not SKIP_PARTS & set(path.relative_to(ROOT).parts):
                yield path


def _rel(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


def _python_statements(path: Path) -> Iterator[tuple[str, str]]:
    text = path.read_text(encoding="utf-8")
    tree = ast.parse(text)
    skip: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            skip.update(id(part) for part in node.values)
        body = getattr(node, "body", None)
        if isinstance(body, list) and body and isinstance(body[0], ast.Expr):
            skip.add(id(body[0].value))  # docstring
    for node in ast.walk(tree):
        is_str = isinstance(node, ast.Constant) and isinstance(node.value, str)
        if id(node) in skip or not (is_str or isinstance(node, ast.JoinedStr)):
            continue
        segment = ast.get_source_segment(text, node) or ""
        if CREATE.search(segment):
            yield f"{_rel(path)}:{node.lineno}", segment


def _sql_statements(path: Path) -> Iterator[tuple[str, str]]:
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if CREATE.search(line):
            yield f"{_rel(path)}:{number}", line


def _workflow_statements(path: Path) -> Iterator[tuple[str, str]]:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    for job_name, job in (data.get("jobs") or {}).items():
        for index, step in enumerate(job.get("steps") or []):
            for line in str(step.get("run", "")).splitlines():
                if CREATE.search(line):
                    yield f"{_rel(path)} jobs.{job_name}.steps[{index}]", line


def create_statements() -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    for path in _files("*.py"):
        found += _python_statements(path)
    for path in _files("*.sql"):
        found += _sql_statements(path)
    for path in sorted((ROOT / ".github" / "workflows").glob("*.y*ml")):
        found += _workflow_statements(path)
    return found


@pytest.mark.parametrize(
    "statement",
    [
        "CREATE DATABASE x (TRANSIENT)",
        'f"CREATE DATABASE IF NOT EXISTS {name} (TRANSIENT)"',
        "create database x (transient)",
    ],
)
def test_transient_creates_are_accepted(statement):
    assert is_transient_create(statement)


@pytest.mark.parametrize(
    "statement",
    [
        "CREATE DATABASE IF NOT EXISTS repopulse",
        'f"CREATE DATABASE {name}"',
        "CREATE OR REPLACE DATABASE x (TRANSIENT)",
        "create or  replace database x (TRANSIENT)",
    ],
)
def test_standard_or_replacing_creates_are_rejected(statement):
    assert not is_transient_create(statement)


def test_the_scan_sees_every_known_create_site():
    seen = {where.split(":")[0] for where, _ in create_statements()}
    assert KNOWN_SITES <= seen, sorted(KNOWN_SITES - seen)


def test_every_create_database_is_transient_and_never_replaces():
    offenders = [
        f"{where}: {stmt}" for where, stmt in create_statements() if not is_transient_create(stmt)
    ]
    assert not offenders, "standard database created at:\n" + "\n".join(offenders)


def _offenders(found):
    return [stmt for _, stmt in found if not is_transient_create(stmt)]


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setattr(sys.modules[__name__], "ROOT", tmp_path)
    return tmp_path


def test_a_standard_create_split_over_lines_in_sql_is_found(root):
    path = root / "transform" / "x.sql"
    path.parent.mkdir()
    path.write_text("CREATE\n  DATABASE repopulse;\n", encoding="utf-8")
    assert _offenders(_sql_statements(path))


def test_a_standard_create_split_over_lines_in_a_workflow_is_found(root):
    path = root / "w.yml"
    path.write_text(
        "jobs:\n  j:\n    steps:\n      - run: |\n"
        "          duckdb md: <<'SQL'\n          CREATE\n            DATABASE repopulse;\n"
        "          SQL\n",
        encoding="utf-8",
    )
    assert _offenders(_workflow_statements(path))


@pytest.mark.parametrize(
    "source",
    [
        'con.execute("CREATE DATABASE a (TRANSIENT); CREATE DATABASE b")\n',
        'con.execute("CREATE "\n            "DATABASE b")\n',
        'con.execute(f"""\n    CREATE DATABASE {name} (TRANSIENT);\n    CREATE DATABASE b\n""")\n',
    ],
)
def test_a_standard_create_hidden_in_a_python_string_is_found(root, source):
    path = root / "x.py"
    path.write_text(source, encoding="utf-8")
    assert _offenders(_python_statements(path))
