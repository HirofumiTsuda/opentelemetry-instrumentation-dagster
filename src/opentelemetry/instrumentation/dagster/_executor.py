"""Swaps every job's executor for `dagster_otel.traced_executor(<that executor>)`, so a
run emits a run-level root span without the user editing `definitions.py`.

`JobDefinition.executor_def` is the one place both sides read the executor from: the
run worker builds the executor from it, and a step decides from it whether its run has
a run span (`dagster_otel`'s `run_span_enabled`). So patching that property is enough,
and it is the same in every process, provided each process is instrumented.

A plain `property` replacement, not wrapt: wrapt wraps callables, and this is a
descriptor. The original is kept so `uninstrument()` can put it back.
"""

from typing import Any

from dagster_otel import traced_executor

from dagster import ExecutorDefinition, JobDefinition

_original: Any = None

#: `executor_def` is read many times per run and `traced_executor()` builds a new
#: definition each time, so remember the result for each original. The original is
#: kept in the value, which keeps its `id()` from being reused.
_wrapped: dict[int, tuple[ExecutorDefinition, ExecutorDefinition]] = {}


def _swapped(original: ExecutorDefinition) -> ExecutorDefinition:
    cached = _wrapped.get(id(original))
    if cached is not None:
        return cached[1]
    try:
        wrapped = traced_executor(original)
    except ValueError:
        # An executor with no creation function cannot be wrapped. Leave it alone.
        wrapped = original
    _wrapped[id(original)] = (original, wrapped)
    return wrapped


def _install_executor_swap() -> None:
    global _original
    if _original is not None:
        return
    _original = JobDefinition.__dict__["executor_def"]

    def executor_def(self: JobDefinition) -> ExecutorDefinition:
        return _swapped(_original.fget(self))

    JobDefinition.executor_def = property(executor_def, doc=_original.__doc__)  # type: ignore[method-assign,assignment]


def _remove_executor_swap() -> None:
    global _original
    if _original is None:
        return
    JobDefinition.executor_def = _original  # type: ignore[method-assign,assignment]
    _original = None
    _wrapped.clear()
