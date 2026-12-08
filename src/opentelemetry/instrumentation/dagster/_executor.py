"""Swaps every job's executor for `dagster_otel.traced_executor(<that executor>)`, so a
run emits a run-level root span without the user editing `definitions.py`.

`JobDefinition.executor_def` is the one place both sides read the executor from: the
run worker builds the executor from it, and a step decides from it whether its run has
a run span (`dagster_otel`'s `run_span_enabled`). So patching that property is enough,
and it is the same in every process, provided each process is instrumented.

A plain `property` replacement, not wrapt: wrapt wraps callables, and this is a
descriptor. The instrumentor owns one `ExecutorSwap`, which keeps the original so
`uninstrument()` can put it back.
"""

from dagster_otel import traced_executor

from dagster import ExecutorDefinition, JobDefinition


def _traced(original: ExecutorDefinition) -> ExecutorDefinition:
    # Cheap (about 2 microseconds) and read a few times per run, so not cached.
    try:
        return traced_executor(original)
    except ValueError:
        # An executor with no creation function cannot be wrapped. Leave it alone.
        return original


class ExecutorSwap:
    def __init__(self) -> None:
        self._original: property | None = None

    def install(self) -> None:
        if self._original is not None:
            return
        original = JobDefinition.__dict__["executor_def"]
        self._original = original

        def executor_def(job: JobDefinition) -> ExecutorDefinition:
            return _traced(original.fget(job))

        JobDefinition.executor_def = property(executor_def, doc=original.__doc__)  # type: ignore[method-assign,assignment]

    def remove(self) -> None:
        if self._original is None:
            return
        JobDefinition.executor_def = self._original  # type: ignore[method-assign,assignment]
        self._original = None
