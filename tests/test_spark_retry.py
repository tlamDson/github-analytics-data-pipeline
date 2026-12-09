"""The session ``spark`` fixture retries a JVM start that failed on a transient network error.

CI run 44064181198 (push to develop, the same code as two green PR runs): ``spark-submit`` could
not fetch the Delta/Iceberg jars from Maven Central (``unresolved dependency ... not found``), so
PySpark raised ``JAVA_GATEWAY_EXITED`` and every ``@pytest.mark.spark`` test errored at setup.
``spark_retry.start_with_retry`` is what the fixture wraps ``getOrCreate`` in.
"""

import ast
import os
import sys
from pathlib import Path

import pytest
from spark_retry import create_session, start_with_retry

GATEWAY_EXITED = RuntimeError(
    "[JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number."
)


def _flaky(failures: int, error: Exception = GATEWAY_EXITED):
    calls = {"n": 0}

    def build():
        calls["n"] += 1
        if calls["n"] <= failures:
            raise error
        return "session"

    return build, calls


def test_returns_the_result_without_sleeping_when_the_first_start_works():
    build, calls = _flaky(0)
    sleeps: list[float] = []

    assert start_with_retry(build, sleep=sleeps.append) == "session"
    assert calls["n"] == 1
    assert sleeps == []


def test_retries_a_gateway_exit_and_returns_the_session_of_the_later_attempt():
    build, calls = _flaky(2)
    sleeps: list[float] = []

    assert start_with_retry(build, attempts=3, delay=7.0, sleep=sleeps.append) == "session"
    assert calls["n"] == 3
    assert sleeps == [7.0, 7.0]


def test_raises_the_last_gateway_exit_when_every_attempt_fails():
    build, calls = _flaky(10)

    with pytest.raises(RuntimeError, match="JAVA_GATEWAY_EXITED"):
        start_with_retry(build, attempts=3, sleep=lambda _s: None)
    assert calls["n"] == 3


def test_does_not_retry_an_error_that_is_not_a_gateway_exit():
    build, calls = _flaky(10, error=ValueError("bad spark conf"))
    sleeps: list[float] = []

    with pytest.raises(ValueError, match="bad spark conf"):
        start_with_retry(build, sleep=sleeps.append)
    assert calls["n"] == 1
    assert sleeps == []


class _FakeBuilder:
    """A configured ``SparkSession.Builder`` whose ``getOrCreate`` fails ``failures`` times."""

    def __init__(self, failures: int):
        self.build, self.calls = _flaky(failures)

    def getOrCreate(self):  # noqa: N802 - the PySpark method name
        return self.build()


def test_create_session_gets_the_session_on_the_third_attempt():
    """Two gateway exits still give a session: the fixture keeps all 3 attempts."""
    builder = _FakeBuilder(failures=2)
    sleeps: list[float] = []

    assert create_session(builder, sleep=sleeps.append) == "session"
    assert builder.calls["n"] == 3
    assert sleeps == [10.0, 10.0]


def test_create_session_gives_up_after_the_third_attempt():
    builder = _FakeBuilder(failures=3)

    with pytest.raises(RuntimeError, match="JAVA_GATEWAY_EXITED"):
        create_session(builder, sleep=lambda _s: None)
    assert builder.calls["n"] == 3


def _fixture() -> ast.FunctionDef:
    tree = ast.parse((Path(__file__).parent / "conftest.py").read_text(encoding="utf-8"))
    return next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == "spark"
    )


def _fixture_calls() -> list[ast.Call]:
    return [
        call
        for call in ast.walk(_fixture())
        if isinstance(call, ast.Call) and isinstance(call.func, (ast.Name, ast.Attribute))
    ]


def _name(call: ast.Call) -> str:
    return call.func.id if isinstance(call.func, ast.Name) else call.func.attr


def test_spark_fixture_starts_the_session_through_create_session():
    """Guard the wiring: the ``spark`` fixture must not call ``getOrCreate`` itself."""
    called = {_name(call) for call in _fixture_calls()}
    assert "create_session" in called
    assert "getOrCreate" not in called


def test_spark_fixture_keeps_the_default_retry_settings():
    """The fixture passes only the builder, so it gets the 3 attempts tested above."""
    calls = [call for call in _fixture_calls() if _name(call) == "create_session"]
    assert len(calls) == 1
    assert len(calls[0].args) == 1
    assert calls[0].keywords == []


def test_spark_fixture_retries_the_builder_configured_with_delta():
    """The one argument is the unchanged result of ``configure_spark_with_delta_pip``.

    Handing ``create_session`` the bare builder, a started session or a call result would drop
    the Delta/Iceberg jars or start Spark outside the retry.
    """
    configured = {
        target.id
        for node in ast.walk(_fixture())
        if isinstance(node, ast.Assign)
        and isinstance(node.value, ast.Call)
        and _name(node.value) == "configure_spark_with_delta_pip"
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    assert len(configured) == 1
    reassigned = [
        target.id
        for node in ast.walk(_fixture())
        if isinstance(node, (ast.Assign, ast.AugAssign, ast.AnnAssign))
        for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
        if isinstance(target, ast.Name) and target.id in configured
    ]
    assert len(reassigned) == 1
    (call,) = [call for call in _fixture_calls() if _name(call) == "create_session"]
    (arg,) = call.args
    assert isinstance(arg, ast.Name)
    assert arg.id in configured


# Gate run on 2026-12-08, three pytest processes starting Spark at once: one never got a JVM.
#   The process cannot access the file because it is being used by another process.
#   The system cannot find the file ...\Temp\spark-class-launcher-output-13581.txt.
# spark-class2.cmd writes %TEMP%\spark-class-launcher-output-%RANDOM%.txt, and %RANDOM% repeats in
# cmd processes started together; PySpark then waits forever (exit code 0 is not "exited").
@pytest.mark.spark
@pytest.mark.skipif(sys.platform != "win32", reason="spark-class2.cmd is the Windows launcher")
def test_spark_fixture_gives_the_windows_launcher_a_temp_dir_of_this_run(spark, tmp_path_factory):
    del spark
    temp = Path(os.environ["TEMP"])
    assert temp.is_relative_to(tmp_path_factory.getbasetemp())
    assert os.environ["TMP"] == str(temp)
