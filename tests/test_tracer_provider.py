"""`instrument(tracer_provider=...)` sends the spans to that provider.

The standard BaseInstrumentor kwarg, forwarded to dagster-otel's
`configure(tracer_provider=...)` (dagster-otel#92). Run through a real materialization:
what matters is which provider's exporter receives the span of a real step."""

from collections.abc import Iterator

import dagster
import pytest
from dagster_otel import DeterministicRunIdGenerator, _setup
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from opentelemetry.instrumentation.dagster import DagsterInstrumentor


@pytest.fixture(autouse=True)
def _forget_the_provider(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """dagster-otel has no public way to unset a provider; tests put it back."""
    monkeypatch.setattr(_setup._Settings, "tracer_provider", None)
    yield


def _own_provider() -> tuple[TracerProvider, InMemorySpanExporter]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider(id_generator=DeterministicRunIdGenerator())
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider, exporter


def test_the_given_provider_receives_the_spans_and_the_global_one_does_not(
    spans: InMemorySpanExporter,
) -> None:
    provider, own = _own_provider()
    instrumentor = DagsterInstrumentor()
    instrumentor.instrument(tracer_provider=provider)
    try:

        @dagster.asset
        def my_asset(context) -> int:
            return 1

        assert dagster.materialize([my_asset]).success
    finally:
        instrumentor.uninstrument()

    assert [s.name for s in own.get_finished_spans()] == ["my_asset"]
    assert spans.get_finished_spans() == ()


def test_without_one_the_global_provider_still_receives_them(
    spans: InMemorySpanExporter,
) -> None:
    instrumentor = DagsterInstrumentor()
    instrumentor.instrument()
    try:

        @dagster.asset
        def my_asset(context) -> int:
            return 1

        assert dagster.materialize([my_asset]).success
    finally:
        instrumentor.uninstrument()

    assert "my_asset" in [s.name for s in spans.get_finished_spans()]
