import pytest
from dagster_otel import DeterministicRunIdGenerator
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from opentelemetry import trace


@pytest.fixture(scope="session", autouse=True)
def _otel_test_provider() -> InMemorySpanExporter:
    """One TracerProvider(InMemorySpanExporter) for the whole test session --
    set_tracer_provider() only takes effect on the first call per process, same
    reasoning as dagster-otel's own conftest.py."""
    exporter = InMemorySpanExporter()
    # dagster-otel's ID generator, as a real deployment has: it is what lets a run span
    # and its steps agree on the run span's id.
    provider = TracerProvider(id_generator=DeterministicRunIdGenerator())
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    return exporter


@pytest.fixture
def spans(_otel_test_provider: InMemorySpanExporter) -> InMemorySpanExporter:
    _otel_test_provider.clear()
    return _otel_test_provider


@pytest.fixture(autouse=True)
def _no_run_span_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """The executor swap adds a run span to every run, including `execute_in_process`
    ones. The tests that count a job's spans are about the decorators, so they run
    without it; tests/test_executor_swap.py turns it back on."""
    monkeypatch.setenv("OTEL_PYTHON_DAGSTER_RUN_SPAN", "false")
