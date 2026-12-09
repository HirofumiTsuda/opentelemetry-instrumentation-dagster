"""The executor swap (Issue #59): with the instrumentation on, every job runs under
dagster_otel.traced_executor(<its own executor>), so each run gets a run-level root span
and the user's definitions never have to name `traced_executor`.

Real runs through `execute_job` (which honors the executor, unlike
`execute_in_process`), with `in_process_executor` so no subprocess is needed. Under
`multiprocess` the same property is read in each step process; that is checked by hand
against a real run, see docs/design.md.
"""

import dagster
import pytest
from dagster_otel import traced_executor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from opentelemetry.instrumentation.dagster import RUN_SPAN_ENV_VAR, DagsterInstrumentor


def _build(name: str, executor_def: dagster.ExecutorDefinition) -> dagster.JobDefinition:
    # Built inside the function, after instrument(): the ops must be decorated while
    # the decorators are patched, or they would have no step spans at all.
    @dagster.op
    def swap_a() -> int:
        return 1

    @dagster.op
    def swap_b() -> int:
        return 2

    @dagster.op
    def swap_merge(x: int, y: int) -> int:
        return x + y

    @dagster.job(name=name, executor_def=executor_def)
    def job() -> None:
        swap_merge(swap_a(), swap_b())

    return job


def build_swap_job() -> dagster.JobDefinition:
    return _build("swap_job", dagster.in_process_executor)


def build_already_wrapped_job() -> dagster.JobDefinition:
    return _build("wrapped_job", traced_executor(dagster.in_process_executor))


def _run(job_builder=build_swap_job) -> None:
    result = dagster.execute_job(
        dagster.reconstructable(job_builder), instance=dagster.DagsterInstance.ephemeral()
    )
    assert result.success


def _by_name(spans: InMemorySpanExporter) -> dict:
    return {s.name: s for s in spans.get_finished_spans()}


@pytest.fixture
def instrumentor(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv(RUN_SPAN_ENV_VAR, raising=False)  # conftest turns it off by default
    instrumentor = DagsterInstrumentor()
    yield instrumentor
    instrumentor.uninstrument()


def test_run_gets_a_root_span_without_touching_the_job(
    instrumentor: DagsterInstrumentor, spans: InMemorySpanExporter
) -> None:
    instrumentor.instrument()
    _run()
    by_name = _by_name(spans)
    run = by_name["run swap_job"]
    assert run.parent is None
    for step in ("swap_a", "swap_b", "swap_merge"):
        parent = by_name[step].parent
        assert parent is not None and parent.span_id == run.context.span_id
    # The dependencies are Links now, not parents.
    assert {link.context.span_id for link in by_name["swap_merge"].links} == {
        by_name["swap_a"].context.span_id,
        by_name["swap_b"].context.span_id,
    }


def test_run_span_false_keeps_the_executors_as_they_are(
    instrumentor: DagsterInstrumentor, spans: InMemorySpanExporter
) -> None:
    instrumentor.instrument(run_span=False)
    _run()
    by_name = _by_name(spans)
    assert "run swap_job" not in by_name
    assert set(by_name) == {"swap_a", "swap_b", "swap_merge"}


@pytest.mark.parametrize("value", ["false", "0", "no", "OFF"])
def test_env_var_turns_it_off(
    value: str,
    monkeypatch: pytest.MonkeyPatch,
    instrumentor: DagsterInstrumentor,
    spans: InMemorySpanExporter,
) -> None:
    monkeypatch.setenv(RUN_SPAN_ENV_VAR, value)
    instrumentor.instrument()
    _run()
    assert "run swap_job" not in _by_name(spans)


def test_the_keyword_wins_over_the_env_var(
    monkeypatch: pytest.MonkeyPatch,
    instrumentor: DagsterInstrumentor,
    spans: InMemorySpanExporter,
) -> None:
    monkeypatch.setenv(RUN_SPAN_ENV_VAR, "false")
    instrumentor.instrument(run_span=True)
    _run()
    assert "run swap_job" in _by_name(spans)


def test_an_executor_the_user_already_wrapped_is_not_wrapped_twice(
    instrumentor: DagsterInstrumentor, spans: InMemorySpanExporter
) -> None:
    instrumentor.instrument()
    _run(build_already_wrapped_job)
    names = [s.name for s in spans.get_finished_spans()]
    assert names.count("run wrapped_job") == 1


def test_uninstrument_puts_the_original_property_back(instrumentor: DagsterInstrumentor) -> None:
    original = dagster.JobDefinition.__dict__["executor_def"]
    instrumentor.instrument()
    assert dagster.JobDefinition.__dict__["executor_def"] is not original
    instrumentor.uninstrument()
    assert dagster.JobDefinition.__dict__["executor_def"] is original


def test_installing_the_swap_twice_does_not_stack_it() -> None:
    from opentelemetry.instrumentation.dagster._executor import ExecutorSwap

    original = dagster.JobDefinition.__dict__["executor_def"]
    swap = ExecutorSwap()
    swap.install()
    swap.install()
    swap.remove()
    assert dagster.JobDefinition.__dict__["executor_def"] is original


def build_graph_asset_job() -> dagster.JobDefinition:
    # Built after instrument(), and with no `@traced()` anywhere: the spans come from the
    # patched decorators and the swapped executor alone.
    @dagster.op
    def ga_extract() -> int:
        return 1

    @dagster.op
    def ga_transform(x: int) -> int:
        return x + 1

    @dagster.graph_asset
    def my_graph_asset() -> int:
        return ga_transform(ga_extract())

    @dagster.asset
    def ga_downstream(my_graph_asset: int) -> int:
        return my_graph_asset

    return dagster.Definitions(
        assets=[my_graph_asset, ga_downstream],
        jobs=[dagster.define_asset_job("ga_job", executor_def=dagster.in_process_executor)],
    ).resolve_job_def("ga_job")


def test_a_graph_asset_gets_a_span_between_the_run_and_its_ops(
    instrumentor: DagsterInstrumentor, spans: InMemorySpanExporter
) -> None:
    """dagster-otel 0.8.0 (#139): the graph span comes with the swapped-in executor, and
    the Links to what a step depends on are still there (#141 only drops the ones that
    would point at an untraced step, and here every step is traced)."""
    instrumentor.instrument()
    _run(build_graph_asset_job)
    by_name = _by_name(spans)
    run, graph = by_name["run ga_job"], by_name["graph my_graph_asset"]

    assert graph.parent is not None and graph.parent.span_id == run.context.span_id
    for step in ("ga_extract", "ga_transform"):
        parent = by_name[step].parent
        assert parent is not None and parent.span_id == graph.context.span_id, step
    parent = by_name["ga_downstream"].parent
    assert parent is not None and parent.span_id == run.context.span_id

    assert {link.context.span_id for link in by_name["ga_transform"].links} == {
        by_name["ga_extract"].context.span_id
    }
    assert {link.context.span_id for link in by_name["ga_downstream"].links} == {
        by_name["ga_transform"].context.span_id
    }
