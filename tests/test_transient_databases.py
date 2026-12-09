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
CREATE_WORD = re.compile(r"\bCREATE\b", re.I)
CREATE = re.compile(r"CREATE\s+(?:OR\s+REPLACE\s+)?DATABASE\b", re.I)
# A statement ends at `;`, at the quote that closes the string it is written in, or at the end.
STATEMENT_END = ";\"'`"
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


def _block_comment_end(text: str, start: int) -> int:
    """Index after the ``/* */`` comment opened at ``start``; DuckDB nests block comments."""
    depth = 0
    i = start
    while i < len(text):
        if text.startswith("/*", i):
            depth += 1
            i += 2
        elif text.startswith("*/", i):
            depth -= 1
            i += 2
            if depth == 0:
                return i
        else:
            i += 1
    return len(text)


def _statement_from(text: str, start: int) -> str:
    """The statement that starts at ``start``, its SQL comments (``/* */``, ``--``) dropped."""
    out: list[str] = []
    i = start
    while i < len(text):
        if text.startswith("/*", i):
            i = _block_comment_end(text, i)
            out.append(" ")
        elif text.startswith("--", i):
            close = text.find("\n", i)
            i = len(text) if close < 0 else close
        elif text[i] in STATEMENT_END:
            break
        else:
            out.append(text[i])
            i += 1
    return " ".join("".join(out).split())


def statements_in(text: str) -> Iterator[tuple[int, str]]:
    """(line, statement) of every CREATE DATABASE in ``text``, over line breaks and comments."""
    for match in CREATE_WORD.finditer(text):
        statement = _statement_from(text, match.start())
        if CREATE.match(statement):
            yield text.count("\n", 0, match.start()) + 1, statement


def _string_value(node: ast.AST) -> str:
    """The text of a string literal; an f-string keeps its ``{...}`` fields as written."""
    if isinstance(node, ast.Constant):
        return node.value
    return "".join(
        part.value if isinstance(part, ast.Constant) else "{" + ast.unparse(part.value) + "}"
        for part in node.values
    )


def _python_statements(path: Path) -> Iterator[tuple[str, str]]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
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
        for _, statement in statements_in(_string_value(node)):
            yield f"{_rel(path)}:{node.lineno}", statement


def _sql_statements(path: Path) -> Iterator[tuple[str, str]]:
    for line, statement in statements_in(path.read_text(encoding="utf-8")):
        yield f"{_rel(path)}:{line}", statement


def _workflow_statements(path: Path) -> Iterator[tuple[str, str]]:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    for job_name, job in (data.get("jobs") or {}).items():
        for index, step in enumerate(job.get("steps") or []):
            for _, statement in statements_in(str(step.get("run", ""))):
                yield f"{_rel(path)} jobs.{job_name}.steps[{index}]", statement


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


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE /* a\n   note */ DATABASE repopulse;\n",
        "CREATE -- a note\n  DATABASE repopulse;\n",
        "CREATE /* x */ OR /* y */ REPLACE DATABASE repopulse (TRANSIENT);\n",
        "CREATE DATABASE repopulse /*\n  (TRANSIENT)\n*/;\n",
        "CREATE DATABASE repopulse -- (TRANSIENT)\n;\n",
        "CREATE/* x */DATABASE repopulse;\n",
        # DuckDB nests block comments: `(TRANSIENT)` and `DATABASE` below are still commented out.
        "CREATE DATABASE repopulse /* a /* b */ (TRANSIENT) */;\n",
        "CREATE /* a /* b */ x */ DATABASE repopulse;\n",
    ],
)
def test_a_standard_create_behind_a_sql_comment_is_found(root, sql):
    path = root / "x.sql"
    path.write_text(sql, encoding="utf-8")
    assert _offenders(_sql_statements(path)), list(_sql_statements(path))


def test_a_standard_create_behind_a_comment_in_a_python_string_is_found(root):
    path = root / "x.py"
    path.write_text('con.execute("""CREATE /* x */\n DATABASE b""")\n', encoding="utf-8")
    assert _offenders(_python_statements(path))


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE DATABASE repopulse /* a note */ (TRANSIENT);\n",
        "CREATE DATABASE repopulse /* don't; stop */ (TRANSIENT);\n",
        "CREATE DATABASE repopulse -- it's new\n  (TRANSIENT);\n",
        "CREATE DATABASE repopulse /* a /* b */ c; */ (TRANSIENT);\n",
    ],
)
def test_a_transient_create_with_a_comment_is_accepted(root, sql):
    path = root / "x.sql"
    path.write_text(sql, encoding="utf-8")
    found = list(_sql_statements(path))
    assert found and not _offenders(found), found
